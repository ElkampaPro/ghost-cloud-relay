'use strict';

const { timingSafeEqual } = require('crypto');
const {
    extractExplicitUserId,
    areCookiesEquivalent,
    extractStableAccountId,
    storedSessionIdentity,
    generateRecoveryKey
} = require('./session-utils');
const { restorePendingTransaction, finalizeTransactionJournal } = require('./transaction-recovery');

function constantTimeEqual(a, b) {
    if (typeof a !== 'string' || typeof b !== 'string' || !a || !b) return false;
    const ba = Buffer.from(a, 'utf8');
    const bb = Buffer.from(b, 'utf8');
    return ba.length === bb.length && timingSafeEqual(ba, bb);
}

function extractRecoveryKey(req) {
    const raw = (req.headers && (req.headers['x-ghost-recovery-key'] || req.headers['x-ghost-admin-key'])) ||
                (req.body && (req.body.recoveryKey || req.body.adminKey));
    return raw ? String(raw).trim() : null;
}

function authorizeAccountAccess(acc, { req, candidateUtk, candidateCookies, getAdminRecoveryKey, checkAuth }) {
    const historicTokens = Array.isArray(acc.historicUtks) ? acc.historicUtks : [];
    const historicPhpSessids = Array.isArray(acc.historicPhpSessids) ? acc.historicPhpSessids : [];
    const activeTokens = Array.isArray(acc.utks) ? acc.utks : [];
    if (acc.utk && !activeTokens.includes(acc.utk) && !acc.revoked) {
        activeTokens.push(acc.utk);
    }

    const reqToken = (req.headers && req.headers['x-ghost-token']) ||
                     (req.body && (req.body.existingToken || req.body.sessionToken));
    const cleanReqToken = reqToken ? String(reqToken).trim() : null;
    const cleanRecoveryKey = extractRecoveryKey(req);
    const adminKey = getAdminRecoveryKey();
    const hasIndependentRecoveryCredential = Boolean(
        cleanRecoveryKey && (
            constantTimeEqual(cleanRecoveryKey, acc.recoveryKey) ||
            constantTimeEqual(cleanRecoveryKey, adminKey)
        )
    );
    const isMasterAuthed = Boolean(checkAuth(req));

    if (acc.revoked) {
        if (cleanReqToken && historicTokens.includes(cleanReqToken)) {
            return { ok: false, status: 403, error: 'Forbidden: revoked session token cannot authorize account recovery or replacement. Independent recovery credential required.' };
        }
        if (candidateUtk && historicTokens.includes(candidateUtk)) {
            return { ok: false, status: 403, error: 'Forbidden: revoked token is expired for all purposes and cannot reactivate itself as an account token' };
        }
        const candidatePhp = (candidateCookies || '').match(/PHPSESSID=([^;]+)/i);
        if (candidatePhp && historicPhpSessids.includes(candidatePhp[1].trim())) {
            return { ok: false, status: 403, error: 'Forbidden: expired session cookie from revoked session cannot authorize account recovery' };
        }
        if (!candidateUtk || !hasIndependentRecoveryCredential) {
            return { ok: false, status: 403, error: 'Forbidden: re-enrolling a revoked account requires independent recovery authorization (recoveryKey or adminKey)' };
        }
        return { ok: true, hasIndependentRecoveryCredential: true };
    }

    const isExistingActiveToken = candidateUtk && activeTokens.includes(candidateUtk);
    if (candidateUtk && historicTokens.includes(candidateUtk) && !isExistingActiveToken) {
        return { ok: false, status: 403, error: 'Forbidden: historic token cannot be reused as active token' };
    }
    if (cleanReqToken && historicTokens.includes(cleanReqToken) && !activeTokens.includes(cleanReqToken)) {
        return { ok: false, status: 403, error: 'Forbidden: revoked session token cannot authorize new token enrollment. Active account token or independent recovery credential required.' };
    }
    const hasProvenActiveToken = cleanReqToken && activeTokens.includes(cleanReqToken);
    if (activeTokens.length > 0 && !isExistingActiveToken && !hasProvenActiveToken && !hasIndependentRecoveryCredential && !isMasterAuthed) {
        return { ok: false, status: 403, error: 'Forbidden: existing account token required to enroll new token for this account' };
    }
    return { ok: true, hasIndependentRecoveryCredential };
}

/**
 * Register session registration, revocation, cleanup, and diagnostic routes.
 */
function registerSessionRoutes(app, deps) {
    const {
        fs,
        requireAuth,
        checkAuth,
        storageRoute,
        getOwnerId,
        getAdminRecoveryKey,
        getSessionData,
        setSessionData,
        getAccountSessions,
        setAccountSessions,
        getMessages,
        setMessages,
        getOwnerSeqCounters,
        setOwnerSeqCounters,
        getDeletionCutoffs,
        setDeletionCutoffs,
        getStorageHealth,
        setStorageHealth,
        reconcileRecoveredMessagesList,
        reconcileOwnerSequenceHorizons,
        nextOwnerSeq,
        rollbackOwnerSeq,
        applyRetentionPolicy,
        saveJsonAsync,
        loadJson,
        addLog,
        socketPolling,
        setTimeoutFn,
        files
    } = deps;

    function escapeBasicHtml(str) {
        return String(str || '')
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    async function performRevocation(req, res) {
        const snapshotAccounts = JSON.parse(JSON.stringify(getAccountSessions() || {}));
        const snapshotSession = getSessionData() ? JSON.parse(JSON.stringify(getSessionData())) : null;
        const nextAccounts = JSON.parse(JSON.stringify(snapshotAccounts));
        const messages = getMessages();
        let nextSession = snapshotSession ? JSON.parse(JSON.stringify(snapshotSession)) : null;

        const clientToken = (req.headers && req.headers['x-ghost-token']) ||
                            (req.body && (req.body.existingToken || req.body.sessionToken || req.body.token));

        let targetKey = null;
        if (clientToken && typeof clientToken === 'string' && clientToken.trim()) {
            const cleanToken = clientToken.trim();
            for (const [key, acc] of Object.entries(nextAccounts)) {
                if (acc.utk === cleanToken || (Array.isArray(acc.utks) && acc.utks.includes(cleanToken)) || (Array.isArray(acc.historicUtks) && acc.historicUtks.includes(cleanToken))) {
                    targetKey = key;
                    break;
                }
            }
            if (!targetKey) {
                return res.status(401).json({ ok: false, error: 'Unauthorized: invalid account token for revocation' });
            }
        } else {
            const activeEntries = Object.entries(nextAccounts).filter(([, acc]) => acc && !acc.revoked);
            const anyHasDataOrIdentity = activeEntries.some(([k, acc]) => {
                const hasMsgs = messages.some(m => Boolean(m.owner) && m.owner === k);
                const hasExplicitId = Boolean(extractExplicitUserId(acc.cookies));
                return hasMsgs || hasExplicitId;
            }) || (nextSession && Boolean(extractExplicitUserId(nextSession.cookies)));

            if (activeEntries.length > 1 || anyHasDataOrIdentity) {
                return res.status(401).json({ ok: false, error: 'Unauthorized: account token is required to revoke an account with stored data or identity' });
            } else if (activeEntries.length === 1) {
                targetKey = activeEntries[0][0];
            }
        }

        let accountsModified = false;
        if (targetKey && nextAccounts[targetKey]) {
            const acc = nextAccounts[targetKey];
            const hasDataOrIdentity = messages.some(m => Boolean(m.owner) && m.owner === targetKey) ||
                                      Boolean(extractExplicitUserId(acc.cookies)) ||
                                      (Array.isArray(acc.utks) && acc.utks.length > 0) ||
                                      (Array.isArray(acc.historicUtks) && acc.historicUtks.length > 0);

            if (hasDataOrIdentity) {
                acc.revoked = true;
                acc.revokedAt = new Date().toISOString();
                if (!Array.isArray(acc.historicUtks)) acc.historicUtks = [];
                if (Array.isArray(acc.utks)) {
                    for (const t of acc.utks) {
                        if (t && !acc.historicUtks.includes(t)) acc.historicUtks.push(t);
                    }
                }
                if (acc.utk && !acc.historicUtks.includes(acc.utk)) acc.historicUtks.push(acc.utk);
                if (!Array.isArray(acc.historicCookies)) acc.historicCookies = [];
                if (acc.cookies && !acc.historicCookies.includes(acc.cookies)) acc.historicCookies.push(acc.cookies);
                if (!Array.isArray(acc.historicPhpSessids)) acc.historicPhpSessids = [];
                const phpMatch = (acc.cookies || '').match(/PHPSESSID=([^;]+)/i);
                if (phpMatch && !acc.historicPhpSessids.includes(phpMatch[1].trim())) {
                    acc.historicPhpSessids.push(phpMatch[1].trim());
                }
                acc.utks = [];
                acc.utk = '';
                acc.cookies = '';
                acc.lastUpdated = new Date().toISOString();
            } else {
                delete nextAccounts[targetKey];
            }

            if (!await saveJsonAsync(files.ACCOUNTS_FILE, nextAccounts)) {
                return res.status(500).json({ ok: false, error: 'Persistence failure: unable to update accounts file' });
            }
            accountsModified = true;
        }

        const currentSessionKey = nextSession ? extractStableAccountId(nextSession.cookies, nextSession.utk, storedSessionIdentity(nextSession)) : null;
        if (!nextSession) {
            nextSession = { cookies: '', utk: '', userAgent: '', lastUpdated: new Date().toISOString() };
        } else if (currentSessionKey === targetKey || !targetKey || Object.values(nextAccounts).filter(a => !a.revoked).length === 0) {
            const remaining = Object.values(nextAccounts).filter(a => !a.revoked && (a.utk || a.cookies));
            if (remaining.length > 0) {
                nextSession.cookies = remaining[0].cookies || '';
                nextSession.utk = remaining[0].utk || '';
                nextSession.userAgent = remaining[0].userAgent || '';
                nextSession.lastUpdated = new Date().toISOString();
            } else {
                nextSession.cookies = '';
                nextSession.utk = '';
                nextSession.lastUpdated = new Date().toISOString();
            }
        }

        if (!await saveJsonAsync(files.SESSION_FILE, nextSession)) {
            if (accountsModified) {
                await saveJsonAsync(files.ACCOUNTS_FILE, snapshotAccounts).catch(() => false);
            }
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write session file' });
        }

        setAccountSessions(nextAccounts);
        setSessionData(nextSession);
        if (targetKey && snapshotAccounts[targetKey]) {
            socketPolling.disconnectAccountSocket(targetKey);
        }
        if (!nextSession.utk && !nextSession.cookies) {
            for (const k of Array.from(socketPolling.accountSockets.keys())) {
                socketPolling.disconnectAccountSocket(k);
            }
            socketPolling.clearLegacySocket();
        }

        const remainingActiveCount = Object.values(nextAccounts).filter(a => !a.revoked).length;
        addLog(`[API] Session revoked/logged out for account ${targetKey || 'all'}. Remaining active accounts: ${remainingActiveCount}`);
        return res.json({
            ok: true,
            revoked: true,
            accountKey: targetKey,
            remainingAccounts: remainingActiveCount
        });
    }

    app.post('/api/logout', requireAuth, storageRoute((req, res) => performRevocation(req, res)));
    app.post('/api/session/logout', requireAuth, storageRoute((req, res) => performRevocation(req, res)));

    // 6. Update Session / Cookies
    app.post('/api/session', requireAuth, storageRoute(async (req, res) => {
        if (getStorageHealth() && !getStorageHealth().ok) {
            try {
                const recovered = await restorePendingTransaction({
                    fs,
                    transactionFile: files.TRANSACTION_FILE,
                    files,
                    loadJson,
                    writeFileFn: saveJsonAsync,
                    reconcileRecoveredMessagesList,
                    getMessages,
                    applyRecoveredState: (state) => {
                        if (state.deletionCutoffs) setDeletionCutoffs(state.deletionCutoffs);
                        if (state.accounts) setAccountSessions(state.accounts);
                        if (state.messages) setMessages(state.messages);
                        if (state.session) setSessionData(state.session);
                    }
                });
                if (recovered.hadPending && recovered.ok) {
                    setStorageHealth({ ok: true, error: null, lastIncident: null });
                }
            } catch (_) {}
            if (getStorageHealth() && !getStorageHealth().ok) {
                return res.status(503).json({
                    ok: false,
                    error: 'Storage degraded: cannot accept session modifications until storage recovery succeeds',
                    storageHealth: getStorageHealth()
                });
            }
        }

        if (fs.existsSync(files.TRANSACTION_FILE)) {
            const existingTx = loadJson(files.TRANSACTION_FILE, null);
            if (existingTx && existingTx.status && existingTx.status !== 'committed') {
                return res.status(503).json({
                    ok: false,
                    error: 'Cannot update session: an uncommitted transaction is pending recovery',
                    storageHealth: getStorageHealth()
                });
            }
        }
        if (getStorageHealth() && !getStorageHealth().ok) {
            return res.status(503).json({
                ok: false,
                error: 'Cannot update session: storage is currently degraded: ' + (getStorageHealth().error || 'unspecified'),
                storageHealth: getStorageHealth()
            });
        }

        let sessionData = getSessionData();
        let accountSessions = getAccountSessions();
        let messages = getMessages();

        const { cookies, utk, userAgent } = req.body;
        const prevSession = sessionData ? { ...sessionData } : null;
        const isCookieSnapshot = req.body && req.body.cookieSnapshot === true;

        const explicitlyClearingSession = cookies !== undefined && utk !== undefined &&
            !(typeof cookies === 'string' && cookies.trim()) &&
            !(typeof utk === 'string' && utk.trim());
        if (explicitlyClearingSession) {
            return await performRevocation(req, res);
        }

        const candidateUtk = utk !== undefined ? (typeof utk === 'string' ? utk.trim() : '') : (prevSession ? prevSession.utk : '');
        const candidateUserAgent = (userAgent !== undefined && typeof userAgent === 'string' && userAgent.trim())
            ? userAgent.trim()
            : (prevSession ? prevSession.userAgent : '');

        let candidateCookies = '';
        if (cookies !== undefined) {
            candidateCookies = typeof cookies === 'string' ? cookies.trim() : '';
        } else {
            let foundAccForUtk = null;
            if (candidateUtk) {
                for (const [, acc] of Object.entries(accountSessions)) {
                    if (acc && !acc.revoked && (acc.utk === candidateUtk || (Array.isArray(acc.utks) && acc.utks.includes(candidateUtk)))) {
                        foundAccForUtk = acc;
                        break;
                    }
                }
            }
            if (foundAccForUtk) {
                candidateCookies = foundAccForUtk.cookies || '';
            } else if (prevSession && (!candidateUtk || candidateUtk === prevSession.utk)) {
                candidateCookies = prevSession.cookies || '';
            } else {
                candidateCookies = '';
            }
        }

        const incomingPhp = candidateCookies ? candidateCookies.match(/PHPSESSID=([^;]+)/i) : null;
        const incomingUserId = extractExplicitUserId(candidateCookies) || (req.body && (req.body.userId || req.body.user_id)) || (req.headers && req.headers['x-ghost-user-id']);
        let fallbackPhp = null;

        if (!incomingPhp && !isCookieSnapshot) {
            if (candidateUtk) {
                for (const [, acc] of Object.entries(accountSessions)) {
                    if (acc && !acc.revoked && (acc.utk === candidateUtk || (Array.isArray(acc.utks) && acc.utks.includes(candidateUtk)))) {
                        const accUserId = extractExplicitUserId(acc.cookies);
                        if (!incomingUserId || !accUserId || incomingUserId === accUserId) {
                            const m = (acc.cookies || '').match(/PHPSESSID=([^;]+)/i);
                            if (m) { fallbackPhp = m[1]; break; }
                        }
                    }
                }
            }
            if (!fallbackPhp && prevSession && prevSession.cookies && (!candidateUtk || candidateUtk === prevSession.utk)) {
                const prevUserId = extractExplicitUserId(prevSession.cookies);
                if (!incomingUserId || !prevUserId || incomingUserId === prevUserId) {
                    const m = prevSession.cookies.match(/PHPSESSID=([^;]+)/i);
                    if (m) fallbackPhp = m[1];
                }
            }
            if (fallbackPhp) {
                candidateCookies = (candidateCookies ? candidateCookies.replace(/;?\s*$/, '; ') : '') + `PHPSESSID=${fallbackPhp}`;
            }
        }

        const hasIncomingAuth = Boolean(
            candidateCookies && (candidateCookies.includes('PHPSESSID') || candidateCookies.includes('bc_auth') || candidateCookies.includes('chat-session'))
        );
        const cleanRecoveryKey = extractRecoveryKey(req);
        const activeEntries = Object.entries(accountSessions).filter(([, acc]) => acc && !acc.revoked);
        const matchingAcc = activeEntries.find(([, acc]) =>
            (candidateUtk && (acc.utk === candidateUtk || (Array.isArray(acc.utks) && acc.utks.includes(candidateUtk)))) ||
            (cleanRecoveryKey && acc.recoveryKey === cleanRecoveryKey)
        );

        const isSingleAccountExplicit = req.body && Boolean(req.body.singleAccount);
        if (!hasIncomingAuth && !matchingAcc && !isSingleAccountExplicit && activeEntries.length > 0) {
            return res.status(401).json({
                ok: false,
                error: 'Unauthorized: complete session cookies or matching device token required'
            });
        }

        if (matchingAcc) {
            const [, accObj] = matchingAcc;
            const accUserId = extractExplicitUserId(accObj.cookies);
            if (incomingUserId && accUserId && incomingUserId !== accUserId) {
                return res.status(403).json({
                    ok: false,
                    error: 'Forbidden: user identity mismatch for existing account'
                });
            }
        }

        const accKey = extractStableAccountId(candidateCookies, candidateUtk, incomingUserId);

        if (candidateUtk && accKey) {
            for (const [k, acc] of Object.entries(accountSessions)) {
                if (k !== accKey && acc && !acc.revoked) {
                    const ownsActive = acc.utk === candidateUtk || (Array.isArray(acc.utks) && acc.utks.includes(candidateUtk));
                    if (ownsActive) {
                        const ownerUserId = extractExplicitUserId(acc.cookies);
                        const currentUserId = extractExplicitUserId(candidateCookies);
                        if (ownerUserId && currentUserId && ownerUserId !== currentUserId) {
                            return res.status(409).json({
                                ok: false,
                                error: `Conflict: token "${candidateUtk}" is actively bound to account ${k}; cross-account token transfer between different users is prohibited`
                            });
                        }
                    }
                }
            }
        }

        let authCheck = null;
        if (accKey && accountSessions[accKey]) {
            authCheck = authorizeAccountAccess(accountSessions[accKey], {
                req,
                candidateUtk,
                candidateCookies,
                getAdminRecoveryKey,
                checkAuth
            });
            if (!authCheck.ok) {
                return res.status(authCheck.status).json({ ok: false, error: authCheck.error });
            }
            if (accountSessions[accKey].recoveryKey && req.body && req.body.newRecoveryKey !== undefined) {
                const nextRec = String(req.body.newRecoveryKey || '').trim();
                if (!nextRec) {
                    return res.status(400).json({ ok: false, error: 'Invalid newRecoveryKey' });
                }
                if (!authCheck.hasIndependentRecoveryCredential) {
                    return res.status(403).json({ ok: false, error: 'Forbidden: independent recovery credential required to rotate recoveryKey' });
                }
            }
        }

        let changed = false;
        if (!sessionData) {
            changed = true;
        } else {
            if (!areCookiesEquivalent(candidateCookies, sessionData.cookies)) changed = true;
            if (candidateUtk !== sessionData.utk) changed = true;
            if (candidateUserAgent && sessionData.userAgent && candidateUserAgent !== sessionData.userAgent) changed = true;
            if (sessionData.accountKey !== accKey || storedSessionIdentity(sessionData) !== (incomingUserId ? String(incomingUserId).trim() : null)) {
                changed = true;
            }
        }

        if (!changed) {
            if (candidateCookies && candidateCookies !== sessionData.cookies) {
                sessionData.cookies = candidateCookies;
                if (accKey && accountSessions[accKey]) {
                    accountSessions[accKey].cookies = candidateCookies;
                }
            }
            if (accKey && accountSessions[accKey] && req.body && req.body.newRecoveryKey !== undefined && authCheck && authCheck.hasIndependentRecoveryCredential) {
                const candidateAccounts = JSON.parse(JSON.stringify(accountSessions));
                candidateAccounts[accKey].recoveryKey = String(req.body.newRecoveryKey).trim();
                candidateAccounts[accKey].lastUpdated = new Date().toISOString();
                if (!await saveJsonAsync(files.ACCOUNTS_FILE, candidateAccounts)) {
                    return res.status(500).json({ ok: false, error: 'Persistence failure: unable to save rotated recovery key' });
                }
                setAccountSessions(candidateAccounts);
                accountSessions = getAccountSessions();
            }
        }

        if (changed) {
            const snapshotSessionData = prevSession ? JSON.parse(JSON.stringify(prevSession)) : null;
            const snapshotAccountSessions = JSON.parse(JSON.stringify(accountSessions));
            const snapshotMessages = JSON.parse(JSON.stringify(messages));

            sessionData = {
                cookies: candidateCookies,
                userId: incomingUserId ? String(incomingUserId).trim() : null,
                accountKey: accKey,
                utk: candidateUtk,
                userAgent: candidateUserAgent,
                lastUpdated: new Date().toISOString()
            };
            setSessionData(sessionData);

            let migrated = false;
            let txRecord;
            if (accKey) {
                const prevAccKey = prevSession ? extractStableAccountId(prevSession.cookies, prevSession.utk, storedSessionIdentity(prevSession)) : null;
                const prevUserId = storedSessionIdentity(prevSession);
                const currentUserId = storedSessionIdentity(sessionData);
                const isDifferentUser = Boolean(prevUserId && currentUserId && prevUserId !== currentUserId);
                const isSameAccountRenewal = Boolean(
                    prevSession && prevSession.utk && sessionData.utk &&
                    prevSession.utk === sessionData.utk && prevAccKey && prevAccKey !== accKey && !isDifferentUser
                );

                let renewalSourceKey = null;
                if (isSameAccountRenewal) {
                    if (prevAccKey && accountSessions[prevAccKey]) {
                        renewalSourceKey = prevAccKey;
                    } else {
                        for (const [k, acc] of Object.entries(accountSessions)) {
                            if (!acc.revoked && (
                                (sessionData.utk && (acc.utk === sessionData.utk || (Array.isArray(acc.utks) && acc.utks.includes(sessionData.utk)))) ||
                                (Array.isArray(acc.legacyKeys) && acc.legacyKeys.includes(prevAccKey)) ||
                                (prevSession && prevSession.cookies && acc.cookies === prevSession.cookies) ||
                                (prevSession && prevSession.utk && acc.utk === prevSession.utk)
                            )) {
                                renewalSourceKey = k;
                                break;
                            }
                        }
                    }
                }

                if (isSameAccountRenewal && renewalSourceKey && accountSessions[renewalSourceKey]) {
                    accountSessions[accKey] = accountSessions[renewalSourceKey];
                    accountSessions[accKey].accountKey = accKey;
                    accountSessions[accKey].userId = storedSessionIdentity(sessionData);
                    accountSessions[accKey].cookies = sessionData.cookies;
                    accountSessions[accKey].utk = sessionData.utk;
                    accountSessions[accKey].userAgent = sessionData.userAgent;
                    accountSessions[accKey].lastUpdated = sessionData.lastUpdated;
                    accountSessions[accKey].revoked = false;
                    accountSessions[accKey].revokedAt = null;
                    if (!accountSessions[accKey].recoveryKey) {
                        accountSessions[accKey].recoveryKey = (req.body && req.body.newRecoveryKey && String(req.body.newRecoveryKey).trim()) || generateRecoveryKey();
                    } else if (req.body && req.body.newRecoveryKey && authCheck && authCheck.hasIndependentRecoveryCredential) {
                        accountSessions[accKey].recoveryKey = String(req.body.newRecoveryKey).trim();
                    }
                    if (!Array.isArray(accountSessions[accKey].utks)) accountSessions[accKey].utks = [];
                    if (!Array.isArray(accountSessions[accKey].historicUtks)) accountSessions[accKey].historicUtks = [];
                    if (!Array.isArray(accountSessions[accKey].legacyKeys)) accountSessions[accKey].legacyKeys = [];
                    if (renewalSourceKey !== accKey && !accountSessions[accKey].legacyKeys.includes(renewalSourceKey)) {
                        accountSessions[accKey].legacyKeys.push(renewalSourceKey);
                    }
                    if (prevAccKey && prevAccKey !== accKey && !accountSessions[accKey].legacyKeys.includes(prevAccKey)) {
                        accountSessions[accKey].legacyKeys.push(prevAccKey);
                    }
                    if (sessionData.utk) {
                        if (!accountSessions[accKey].utks.includes(sessionData.utk)) accountSessions[accKey].utks.push(sessionData.utk);
                        if (!accountSessions[accKey].historicUtks.includes(sessionData.utk)) accountSessions[accKey].historicUtks.push(sessionData.utk);
                    }
                    if (renewalSourceKey !== accKey) delete accountSessions[renewalSourceKey];
                } else if (!accountSessions[accKey]) {
                    accountSessions[accKey] = {
                        accountKey: accKey,
                        userId: storedSessionIdentity(sessionData),
                        cookies: sessionData.cookies,
                        utk: sessionData.utk,
                        userAgent: sessionData.userAgent,
                        utks: [sessionData.utk].filter(Boolean),
                        historicUtks: [sessionData.utk].filter(Boolean),
                        recoveryKey: generateRecoveryKey(),
                        revoked: false,
                        lastUpdated: sessionData.lastUpdated
                    };
                } else {
                    accountSessions[accKey].revoked = false;
                    accountSessions[accKey].revokedAt = null;
                    accountSessions[accKey].userId = storedSessionIdentity(sessionData);
                    accountSessions[accKey].cookies = sessionData.cookies;
                    accountSessions[accKey].utk = sessionData.utk;
                    accountSessions[accKey].userAgent = sessionData.userAgent;
                    accountSessions[accKey].lastUpdated = sessionData.lastUpdated;
                    if (!accountSessions[accKey].recoveryKey) {
                        accountSessions[accKey].recoveryKey = (req.body.newRecoveryKey && String(req.body.newRecoveryKey).trim()) || generateRecoveryKey();
                    } else if (req.body.newRecoveryKey && authCheck && authCheck.hasIndependentRecoveryCredential) {
                        accountSessions[accKey].recoveryKey = String(req.body.newRecoveryKey).trim();
                    }
                    if (!Array.isArray(accountSessions[accKey].utks)) accountSessions[accKey].utks = [];
                    if (!Array.isArray(accountSessions[accKey].historicUtks)) accountSessions[accKey].historicUtks = [];
                    if (sessionData.utk) {
                        if (!accountSessions[accKey].utks.includes(sessionData.utk)) accountSessions[accKey].utks.push(sessionData.utk);
                        if (!accountSessions[accKey].historicUtks.includes(sessionData.utk)) accountSessions[accKey].historicUtks.push(sessionData.utk);
                    }
                }

                if (sessionData.utk) {
                    for (const [key, acc] of Object.entries(accountSessions)) {
                        if (key !== accKey && Array.isArray(acc.utks)) {
                            acc.utks = acc.utks.filter(t => t !== sessionData.utk);
                            if (acc.utk === sessionData.utk) acc.utk = acc.utks[0] || '';
                        }
                    }
                }

                const isAccountUtk = mOwner => (mOwner === sessionData.utk || (Array.isArray(accountSessions[accKey].utks) && accountSessions[accKey].utks.includes(mOwner))) &&
                                              mOwner !== accKey && !isDifferentUser;
                const isRenewalOwner = mOwner => Boolean(
                    isSameAccountRenewal && mOwner && (
                        mOwner === prevAccKey ||
                        mOwner === renewalSourceKey ||
                        (accountSessions[accKey].legacyKeys && accountSessions[accKey].legacyKeys.includes(mOwner)) ||
                        (prevSession && prevSession.cookies && mOwner === prevSession.cookies.match(/PHPSESSID=([^;]+)/i)?.[1]?.trim()) ||
                        (prevSession && prevSession.utk && mOwner === prevSession.utk)
                    )
                );
                messages.forEach(m => {
                    if (m.owner) {
                        if (isRenewalOwner(m.owner) || isAccountUtk(m.owner)) {
                            m.owner = accKey;
                            migrated = true;
                        }
                    }
                });

                if (req.body.singleAccount || req.body.replaceOthers) {
                    for (const [k, acc] of Object.entries(accountSessions)) {
                        if (k !== accKey && acc) {
                            acc.revoked = true;
                            socketPolling.disconnectAccountSocket(k);
                        }
                    }
                    addLog(`[Accounts] Single-Account Mode: Set ${accKey} as the only active cloud account.`);
                }

                txRecord = {
                    id: 'tx_' + Date.now() + '_' + Math.random().toString(36).slice(2, 8),
                    status: 'pending',
                    timestamp: Date.now(),
                    accKey,
                    previous: {
                        accounts: snapshotAccountSessions,
                        messages: snapshotMessages,
                        session: snapshotSessionData
                    }
                };
                if (!await saveJsonAsync(files.TRANSACTION_FILE, txRecord)) {
                    setSessionData(snapshotSessionData);
                    setAccountSessions(snapshotAccountSessions);
                    setMessages(snapshotMessages);
                    const degraded = { ok: false, error: 'Transaction aborted: unable to write transaction journal to disk', lastIncident: new Date().toISOString() };
                    setStorageHealth(degraded);
                    return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write transaction journal', storageHealth: degraded });
                }

                if (!await saveJsonAsync(files.ACCOUNTS_FILE, accountSessions)) {
                    try { if (fs.existsSync(files.TRANSACTION_FILE)) fs.unlinkSync(files.TRANSACTION_FILE); } catch (_) {}
                    setSessionData(snapshotSessionData);
                    setAccountSessions(snapshotAccountSessions);
                    setMessages(snapshotMessages);
                    return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write accounts file' });
                }

                if (migrated && !await saveJsonAsync(files.MESSAGES_FILE, messages)) {
                    const rolledBack = await saveJsonAsync(files.ACCOUNTS_FILE, snapshotAccountSessions);
                    setSessionData(snapshotSessionData);
                    setAccountSessions(snapshotAccountSessions);
                    setMessages(snapshotMessages);
                    if (!rolledBack) {
                        const degraded = {
                            ok: false,
                            error: 'Multi-file rollback failure: accounts.json could not be restored and is desynchronized until recovery/restart',
                            lastIncident: new Date().toISOString()
                        };
                        setStorageHealth(degraded);
                        txRecord.status = 'rollback_failed';
                        await saveJsonAsync(files.TRANSACTION_FILE, txRecord).catch(() => false);
                        return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write messages file and accounts rollback failed', storageHealth: degraded });
                    }
                    try { if (fs.existsSync(files.TRANSACTION_FILE)) fs.unlinkSync(files.TRANSACTION_FILE); } catch (_) {}
                    return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write messages file' });
                }
            }

            if (!await saveJsonAsync(files.SESSION_FILE, sessionData)) {
                let rollbackFailed = false;
                if (accKey) {
                    if (!await saveJsonAsync(files.ACCOUNTS_FILE, snapshotAccountSessions)) rollbackFailed = true;
                    if (migrated && !await saveJsonAsync(files.MESSAGES_FILE, snapshotMessages)) rollbackFailed = true;
                }
                setSessionData(snapshotSessionData);
                setAccountSessions(snapshotAccountSessions);
                setMessages(snapshotMessages);
                if (rollbackFailed) {
                    const degraded = {
                        ok: false,
                        error: 'Multi-file rollback failure: files could not be restored and are desynchronized until recovery/restart',
                        lastIncident: new Date().toISOString()
                    };
                    setStorageHealth(degraded);
                    if (txRecord) {
                        txRecord.status = 'rollback_failed';
                        await saveJsonAsync(files.TRANSACTION_FILE, txRecord).catch(() => false);
                    }
                    return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write session file and rollback failed', storageHealth: degraded });
                }
                try { if (fs.existsSync(files.TRANSACTION_FILE)) fs.unlinkSync(files.TRANSACTION_FILE); } catch (_) {}
                return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write session file' });
            }

            const finalized = await finalizeTransactionJournal({
                fs,
                transactionFile: files.TRANSACTION_FILE,
                txRecord: txRecord || null,
                saveJsonAsync,
                failureContext: 'commit',
                rollback: async () => {
                    if (accKey) {
                        await saveJsonAsync(files.ACCOUNTS_FILE, snapshotAccountSessions);
                        if (migrated) await saveJsonAsync(files.MESSAGES_FILE, snapshotMessages);
                    }
                    await saveJsonAsync(files.SESSION_FILE, snapshotSessionData);
                    setSessionData(snapshotSessionData);
                    setAccountSessions(snapshotAccountSessions);
                    setMessages(snapshotMessages);
                }
            });
            setStorageHealth(finalized.storageHealth);
            if (!finalized.ok) {
                return res.status(500).json({
                    ok: false,
                    error: 'Persistence failure: transaction could not be safely committed on disk',
                    storageHealth: finalized.storageHealth
                });
            }

            const hasPhp = (sessionData.cookies || '').includes('PHPSESSID');
            addLog(`[API] Session updated (Cookies: ${(sessionData.cookies || '').length} chars, PHPSESSID: ${hasPhp ? 'YES' : 'NO'}). Reconnecting socket...`);
            console.log(`[API] Session updated (Cookies: ${(sessionData.cookies || '').length} chars, PHPSESSID: ${hasPhp}). Reconnecting socket...`);

            if (sessionData.cookies && sessionData.utk) {
                socketPolling.initChatSocket();
                setTimeoutFn(() => socketPolling.pollArabicChatOnce(), 300);
            } else {
                socketPolling.clearLegacySocket();
            }
        }

        if (!(await reconcileOwnerSequenceHorizons())) {
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to preserve account sequence horizon' });
        }
        const activeSession = getSessionData();
        const activeAccounts = getAccountSessions();
        const hasPhp = (activeSession.cookies || '').includes('PHPSESSID');
        const cookieKeys = activeSession.cookies ? activeSession.cookies.split(';').map(c => c.trim().split('=')[0]).filter(Boolean) : [];
        const hasAuthCookies = Boolean(
            activeSession.cookies && (
                hasPhp ||
                activeSession.cookies.includes('bc_auth') ||
                activeSession.cookies.includes('chat-session') ||
                cookieKeys.length > 0
            )
        );
        res.json({
            ok: true,
            changed,
            message: changed ? 'Session updated successfully' : 'Session unchanged',
            socketConnected: socketPolling.getStatus().socketConnected,
            hasPhpsessid: hasPhp || hasAuthCookies,
            hasSessionCookies: hasAuthCookies,
            recoveryKey: (accKey && activeAccounts[accKey]) ? activeAccounts[accKey].recoveryKey : undefined
        });
    }));

    // Clean dead/unauthorized/non-current accounts
    app.post('/api/accounts/clean', requireAuth, storageRoute(async (req, res) => {
        const snapshotAccounts = JSON.parse(JSON.stringify(getAccountSessions() || {}));
        const snapshotSession = getSessionData() ? JSON.parse(JSON.stringify(getSessionData())) : null;
        const nextAccounts = JSON.parse(JSON.stringify(snapshotAccounts));
        const nextSession = snapshotSession ? JSON.parse(JSON.stringify(snapshotSession)) : {};
        let purgedCount = 0;
        const removedKeys = [];
        const currentOwner = await getOwnerId(req);
        const reqBody = req.body || {};
        let keepKey = reqBody.keepKey || (currentOwner && !currentOwner.startsWith('unauthorized_') ? currentOwner : null);
        const keepUserId = reqBody.userId || (req.headers && req.headers['x-ghost-user-id']);

        if (keepKey && !nextAccounts[keepKey]) {
            for (const [k, acc] of Object.entries(nextAccounts)) {
                if (k === keepKey ||
                    acc.accountKey === keepKey ||
                    acc.utk === keepKey ||
                    (Array.isArray(acc.utks) && acc.utks.includes(keepKey)) ||
                    (acc.userId && String(acc.userId) === String(keepKey)) ||
                    (extractExplicitUserId(acc.cookies) === String(keepKey))) {
                    keepKey = k;
                    break;
                }
            }
        }

        if (!keepKey && keepUserId) {
            const cleanUid = String(keepUserId).trim();
            for (const [k, acc] of Object.entries(nextAccounts)) {
                const accUid = acc.userId || extractExplicitUserId(acc.cookies);
                if (accUid && String(accUid) === cleanUid) {
                    keepKey = k;
                    break;
                }
            }
        }

        if (!keepKey) {
            const activeKeys = Object.keys(nextAccounts).filter(k => nextAccounts[k] && !nextAccounts[k].revoked);
            if (activeKeys.length > 0) keepKey = activeKeys[0];
        }

        for (const [k, acc] of Object.entries(nextAccounts)) {
            const sockEntry = socketPolling.accountSockets.get(k);
            const isTarget = keepKey ? (k !== keepKey) : (acc.revoked || (sockEntry && sockEntry.authExpired));
            if (isTarget) {
                removedKeys.push(k);
                delete nextAccounts[k];
                purgedCount++;
            }
        }

        let sessionUpdated = false;
        if (keepKey && nextAccounts[keepKey]) {
            nextSession.cookies = nextAccounts[keepKey].cookies || '';
            nextSession.utk = nextAccounts[keepKey].utk || '';
            nextSession.userAgent = nextAccounts[keepKey].userAgent || '';
            nextSession.lastUpdated = nextAccounts[keepKey].lastUpdated || new Date().toISOString();
            sessionUpdated = true;
        }

        if (!await saveJsonAsync(files.ACCOUNTS_FILE, nextAccounts)) {
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to update accounts file' });
        }
        if (sessionUpdated && !await saveJsonAsync(files.SESSION_FILE, nextSession)) {
            await saveJsonAsync(files.ACCOUNTS_FILE, snapshotAccounts).catch(() => false);
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write session file' });
        }

        setAccountSessions(nextAccounts);
        if (sessionUpdated) setSessionData(nextSession);
        for (const k of removedKeys) {
            socketPolling.disconnectAccountSocket(k);
        }

        addLog(`[Accounts] Cleaned up ${purgedCount} dead or inactive account(s) from cloud relay. Kept: [${keepKey}].`);
        res.json({ ok: true, purgedCount, keptAccount: keepKey, activeAccounts: Object.keys(nextAccounts) });
    }));

    // 7. Test Message Injector
    app.post('/api/test-msg', requireAuth, storageRoute(async (req, res) => {
        const { peer, name, message } = req.body || {};
        const testPeer = String(peer || '9999').replace(/["'<>]/g, '').slice(0, 64) || '9999';
        const testName = String(name || 'تجربة سحابية 👻').slice(0, 120);
        const testText = String(message || 'هذه رسالة واردة تم التقاطها عبر السيرفر السحابي أثناء إغلاق المتصفح!');

        const testOwner = await getOwnerId(req);
        if (!testOwner || testOwner.startsWith('unauthorized_')) {
            return res.status(401).json({ ok: false, error: 'Unauthorized: valid account token is required' });
        }

        const previousCounters = typeof getOwnerSeqCounters === 'function' ? { ...getOwnerSeqCounters() } : null;
        const testMsg = {
            id: 'msg_test_' + Date.now(),
            seq: await nextOwnerSeq(testOwner),
            peerId: testPeer,
            name: testName,
            avatar: 'default_images/avatar/default_avatar.png',
            text: testText,
            html: `<div class="target_private">${escapeBasicHtml(testText)}</div>`,
            time: new Date().toLocaleTimeString('ar-EG', { hour: '2-digit', minute: '2-digit' }),
            timestamp: Date.now(),
            type: 'received',
            synced: false,
            owner: testOwner
        };

        const rawCandidate = [...getMessages(), testMsg];
        const candidate = typeof applyRetentionPolicy === 'function' ? applyRetentionPolicy(rawCandidate) : rawCandidate;
        if (!await saveJsonAsync(files.MESSAGES_FILE, candidate)) {
            if (typeof rollbackOwnerSeq === 'function' && previousCounters) {
                await rollbackOwnerSeq(previousCounters);
            } else if (previousCounters && files.OWNER_SEQUENCES_FILE) {
                await saveJsonAsync(files.OWNER_SEQUENCES_FILE, previousCounters).catch(() => false);
                if (typeof setOwnerSeqCounters === 'function') setOwnerSeqCounters(previousCounters);
            }
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write messages file' });
        }
        setMessages(candidate);

        res.json({ ok: true, message: 'Test message added to cloud storage', data: testMsg });
    }));

    // 8. Clear Messages API
    app.post('/api/clear', requireAuth, storageRoute(async (req, res) => {
        const currentOwner = await getOwnerId(req);
        if (!currentOwner || currentOwner.startsWith('unauthorized_')) {
            return res.status(401).json({ ok: false, error: 'Unauthorized: valid account token is required' });
        }
        const currentMessages = getMessages();
        const remaining = currentMessages.filter(m => String(m.owner || '') !== String(currentOwner));
        if (!await saveJsonAsync(files.MESSAGES_FILE, remaining)) {
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write messages file' });
        }
        setMessages(remaining);
        res.json({ ok: true, cleared: currentMessages.length - remaining.length, message: 'Account messages cleared' });
    }));
}

module.exports = { registerSessionRoutes };
