'use strict';

const { areCookiesEquivalent, extractStableAccountId, storedSessionIdentity, isDuplicateMessage } = require('./session-utils');

const SOCKET_CONNECT_TIMEOUT = 20000;
const DEFAULT_USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36';

/**
 * Create the multi-account upstream Socket.IO pool and 24/7 HTTP polling engine.
 * Keeps upstream network I/O outside storageTransactions until state commits.
 */
function createSocketPollingEngine({
    io,
    fetchImpl,
    siteUrl,
    socketPath,
    messagesFile,
    storageEvent,
    storageTransactions,
    addLog,
    getSessionData,
    getAccountSessions,
    getMessages,
    setMessages,
    isGracefulShutdownStarted,
    parseIncomingMessage,
    isPeerTombstoned,
    nextOwnerSeq,
    rollbackOwnerSeq,
    getOwnerSeqCounters,
    setOwnerSeqCounters,
    ownerSequencesFile,
    applyRetentionPolicy,
    saveJsonAsync,
    recordIncomingToPendingTransaction,
    persistPrivateDeletion,
    persistPrivateReaction,
    timers = { setTimeout, setInterval, clearTimeout, clearInterval }
}) {
    const accountSockets = new Map();
    const accountHeartbeats = new Map();
    const accountPollSchedule = new Map();

    let chatSocket = null;
    let socketConnected = false;
    let lastConnectedTime = null;
    let lastError = null;
    let socketConnectingStartedAt = null;
    let pollIntervalTimer = null;
    let pollStartTimer = null;
    let pollWatchdogTimer = null;
    let isPollingActive = false;

    const lastPollStats = {
        lastPollTime: null,
        status: 'idle',
        lastUnreadFound: 0,
        totalCycles: 0,
        lastError: null
    };

    function disconnectAccountSocket(accKey) {
        if (accountSockets.has(accKey)) {
            const item = accountSockets.get(accKey);
            try {
                if (item.socket) {
                    item.socket.removeAllListeners();
                    item.socket.disconnect();
                }
            } catch (_) {}
            accountSockets.delete(accKey);
            addLog(`[SocketPool] Disconnected background socket for account: ${accKey}`);
        }
    }

    function connectAccountSocket(accKey, cookies, utk, userAgent) {
        if (!cookies || !utk) return null;

        if (accountSockets.has(accKey)) {
            const existing = accountSockets.get(accKey);
            const credentialsMatch = existing.utk === utk && areCookiesEquivalent(existing.cookies, cookies);

            // All reconnect paths must pause until the credentials actually change.
            if (credentialsMatch && existing.authExpired) return null;

            if (credentialsMatch && existing.socket) {
                if (cookies && existing.cookies !== cookies) {
                    existing.cookies = cookies;
                }
                if (existing.socket.connected && existing.connected) {
                    existing.connecting = false;
                    return existing.socket;
                }
                const elapsed = existing.connectingStartedAt ? (Date.now() - existing.connectingStartedAt) : 0;
                if (existing.connecting && elapsed < SOCKET_CONNECT_TIMEOUT) {
                    return existing.socket;
                }
                if (typeof existing.socket.connect === 'function') {
                    try {
                        existing.connecting = true;
                        existing.connectingStartedAt = Date.now();
                        existing.socket.connect();
                        if (existing.socket.connected) {
                            existing.connected = true;
                            existing.connecting = false;
                            existing.lastError = null;
                        }
                        return existing.socket;
                    } catch (_) {
                        existing.connecting = false;
                    }
                }
            }
            disconnectAccountSocket(accKey);
        }

        const sessionData = getSessionData();
        const headers = {
            'Origin': siteUrl,
            'Referer': siteUrl + '/',
            'User-Agent': userAgent || (sessionData && sessionData.userAgent) || DEFAULT_USER_AGENT,
            'Cookie': cookies
        };

        console.log(`[SocketPool] Connecting socket for account ${accKey} to ${siteUrl}${socketPath}...`);
        try {
            const sock = io(siteUrl, {
                path: socketPath,
                transports: ['websocket', 'polling'],
                extraHeaders: headers,
                reconnection: true,
                reconnectionDelay: 500,
                reconnectionDelayMax: 2500,
                randomizationFactor: 0.2,
                autoConnect: true,
                timeout: 10000
            });

            const entry = {
                socket: sock,
                connected: Boolean(sock.connected),
                connecting: !sock.connected,
                connectingStartedAt: sock.connected ? null : Date.now(),
                cookies,
                utk,
                lastConnectedTime: sock.connected ? new Date().toISOString() : null,
                lastError: null,
                lastMessageTime: null
            };
            accountSockets.set(accKey, entry);
            const ownsCurrentSocket = () => {
                const accounts = getAccountSessions();
                return accountSockets.get(accKey) === entry && accounts[accKey] && !accounts[accKey].revoked;
            };
            chatSocket = sock;
            if (sock.connected) {
                socketConnected = true;
                lastConnectedTime = entry.lastConnectedTime;
            }

            sock.on('connect', () => {
                entry.connected = true;
                entry.connecting = false;
                entry.connectingStartedAt = null;
                entry.lastConnectedTime = new Date().toISOString();
                entry.lastError = null;
                entry.authFailures = 0;
                entry.authExpired = false;
                socketConnected = true;
                lastConnectedTime = entry.lastConnectedTime;
                lastError = null;
                addLog(`[Socket:${accKey}] Connected successfully! Socket ID: ${sock.id}`);
            });

            sock.on('disconnect', (reason) => {
                entry.connected = false;
                entry.connecting = false;
                socketConnected = Array.from(accountSockets.values()).some(e => e.connected);
                addLog(`[Socket:${accKey}] Disconnected (reason: ${reason})`);
            });

            sock.on('connect_error', (err) => {
                entry.connected = false;
                entry.connecting = false;
                entry.lastError = err ? err.message : 'Unknown connect error';
                socketConnected = Array.from(accountSockets.values()).some(e => e.connected);
                lastError = entry.lastError;
                addLog(`[Socket:${accKey}] Connection error: ${entry.lastError}`);

                if (err && (err.message === 'unauthorized' || String(err.message || '').includes('unauthorized'))) {
                    entry.authFailures = (entry.authFailures || 0) + 1;
                    if (entry.authFailures >= 2) {
                        entry.authExpired = true;
                        if (sock && typeof sock.disconnect === 'function') sock.disconnect();
                        addLog(`[Socket:${accKey}] Token expired (unauthorized). Auto-pausing reconnection watchdog until updated session is pushed.`);
                    }
                }
            });

            sock.on('error', (err) => {
                addLog(`[Socket:${accKey}] Generic socket error: ${err}`);
            });

            if (sock.io) {
                sock.io.on('error', (err) => {
                    addLog(`[Socket Manager:${accKey}] Engine error: ${err}`);
                });
                sock.io.on('reconnect_error', (err) => {
                    addLog(`[Socket Manager:${accKey}] Reconnect error: ${err}`);
                });
            }

            sock.onAny((event) => {
                if (event === 'ping' || event === 'pong' || event === 'room-del' || event === 'room-msg' || event.startsWith('room-') || event.startsWith('user-')) {
                    return;
                }
                if (event === 'private-msg' || event.includes('private') || event.includes('msg')) {
                    addLog(`[Socket Event:${accKey}] ${event} (payload redacted for privacy)`);
                } else {
                    addLog(`[Socket Event:${accKey}] ${event}`);
                }
            });

            sock.on('private-msg', storageEvent(async (data) => {
                try {
                    if (!ownsCurrentSocket()) return;
                    entry.lastMessageTime = new Date().toISOString();
                    addLog(`[Socket:${accKey}] Incoming private-msg received!`);
                    const parsed = await parseIncomingMessage(data, accKey);
                    if (!parsed) return;

                    if (isPeerTombstoned(accKey, parsed.peerId, parsed.timestamp)) {
                        addLog(`[Socket:${accKey}] Dropping tombstoned message for peer ${parsed.peerId}`);
                        return;
                    }

                    const currentMessages = getMessages();
                    const exists = currentMessages.some(m => isDuplicateMessage(m, parsed));
                    if (!exists) {
                        const previousCounters = typeof getOwnerSeqCounters === 'function' ? { ...getOwnerSeqCounters() } : null;
                        parsed.seq = await nextOwnerSeq(accKey);
                        const candidate = [...currentMessages, parsed];
                        const trimmed = applyRetentionPolicy(candidate);
                        const saved = await saveJsonAsync(messagesFile, trimmed);
                        if (saved) {
                            setMessages(trimmed);
                            await recordIncomingToPendingTransaction(parsed);
                            addLog(`[Ghost Cloud] Captured message for account ${accKey} (id: ${parsed.id}, seq: ${parsed.seq})`);
                        } else {
                            if (typeof rollbackOwnerSeq === 'function' && previousCounters) {
                                await rollbackOwnerSeq(previousCounters);
                            } else if (previousCounters && typeof saveJsonAsync === 'function' && ownerSequencesFile) {
                                await saveJsonAsync(ownerSequencesFile, previousCounters).catch(() => false);
                                if (typeof setOwnerSeqCounters === 'function') setOwnerSeqCounters(previousCounters);
                            }
                            console.error('[Socket] Failed to persist captured message to disk');
                        }
                    }
                } catch (err) {
                    console.error(`[Socket:${accKey}] Error processing private-msg:`, err);
                }
            }));

            sock.on('private-del', storageEvent(async data => {
                if (!ownsCurrentSocket()) return;
                try { await persistPrivateDeletion(accKey, data); }
                catch (err) { console.error('[Socket] Deletion metadata persistence failed:', err.message); }
            }));
            sock.on('private-react', storageEvent(async data => {
                if (!ownsCurrentSocket()) return;
                try { await persistPrivateReaction(accKey, data); }
                catch (err) { console.error('[Socket] Reaction persistence failed:', err.message); }
            }));

            return sock;
        } catch (e) {
            lastError = e.message;
            addLog(`[Socket:${accKey}] Exception initializing socket: ${e.message}`);
            return null;
        }
    }

    function initChatSocket() {
        const accountSessions = getAccountSessions();
        const sessionData = getSessionData();

        for (const [k] of accountSockets.entries()) {
            const acc = accountSessions[k];
            if (!acc || acc.revoked || !acc.cookies || !acc.utk) {
                disconnectAccountSocket(k);
            }
        }

        let connectedAny = false;
        for (const [accKey, acc] of Object.entries(accountSessions)) {
            if (acc && !acc.revoked && acc.cookies && acc.utk) {
                connectAccountSocket(accKey, acc.cookies, acc.utk, acc.userAgent);
                connectedAny = true;
            }
        }

        if (!connectedAny && sessionData && sessionData.cookies && sessionData.utk) {
            const stableId = extractStableAccountId(sessionData.cookies, sessionData.utk, storedSessionIdentity(sessionData)) || 'default_owner';
            connectAccountSocket(stableId, sessionData.cookies, sessionData.utk, sessionData.userAgent);
        }
    }

    function scheduleAccountHeartbeat(target, headers) {
        if (!target.utk) return Promise.resolve();
        const previous = accountHeartbeats.get(target.key);
        if (previous && (previous.pending || Date.now() - previous.startedAt < 30000)) return previous.pending || Promise.resolve();
        const entry = { startedAt: Date.now(), pending: null };
        const task = (async () => {
            try {
                const response = await fetchImpl(`${siteUrl}/system/chat_log.php`, {
                    method: 'POST',
                    headers,
                    body: `fload=0&caction=0&taction=0&last=0&snum=0&preload=0&priv=0&lastp=0&pcount=0&room=1&notify=0&token=${encodeURIComponent(target.utk)}&r=${Date.now()}`,
                    signal: AbortSignal.timeout(10000)
                });
                if (response.body && typeof response.body.cancel === 'function') await response.body.cancel();
            } catch (_) {} finally { entry.pending = null; }
        })();
        entry.pending = task;
        accountHeartbeats.set(target.key, entry);
        return task;
    }

    async function pollSingleAccount(target) {
        if (!target.cookies && !target.utk) return;
        const sessionData = getSessionData();

        try {
            const headers = {
                'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
                'X-Requested-With': 'XMLHttpRequest',
                'User-Agent': target.userAgent || (sessionData && sessionData.userAgent) || DEFAULT_USER_AGENT,
                'Origin': siteUrl,
                'Referer': `${siteUrl}/`
            };
            if (target.cookies) headers['Cookie'] = target.cookies;

            const bodyData = target.utk ? `token=${encodeURIComponent(target.utk)}` : '';
            const notifyRes = await fetchImpl(`${siteUrl}/system/box/private_notify.php`, {
                method: 'POST',
                headers,
                body: bodyData,
                signal: AbortSignal.timeout(10000)
            });

            scheduleAccountHeartbeat(target, headers);

            if (!notifyRes.ok) {
                lastPollStats.status = `HTTP_${notifyRes.status}`;
                return false;
            }

            const notifyHtml = await notifyRes.text();
            lastPollStats.lastPollTime = new Date().toISOString();
            lastPollStats.totalCycles++;
            lastPollStats.status = 'ok';

            if (!notifyHtml || notifyHtml.trim().length === 0) return true;

            const rawBlocks = notifyHtml.split(/(?=<div[^>]*class="[^"]*ulist_item)/i);
            const peersToCheck = new Map();

            for (const block of rawBlocks) {
                const peerMatch = block.match(/data="(\d+)"/i);
                if (!peerMatch) continue;
                const peerId = peerMatch[1];
                if (!peerId || peerId === '0') continue;

                let name = 'مستخدم ' + peerId;
                const valMatch = block.match(/value="([^"]+)"/i);
                if (valMatch && valMatch[1]) {
                    name = valMatch[1].trim();
                } else {
                    const nameMatch = block.match(/class="[^"]*(?:username|user_name)[^"]*"[^>]*>([^<]+)</i);
                    if (nameMatch && nameMatch[1]) name = nameMatch[1].trim();
                }

                let avatar = 'default_images/avatar/default_avatar.png';
                const avMatch = block.match(/data-av="([^"]+)"/i) || block.match(/<img[^>]*src="([^"]+)"/i);
                if (avMatch && avMatch[1]) avatar = avMatch[1];

                const unreadMatch = block.match(/class="[^"]*pm_notify[^"]*"[^>]*>(\d+)</i);
                const unreadCount = unreadMatch ? parseInt(unreadMatch[1], 10) : 0;
                peersToCheck.set(peerId, { peerId, name, avatar, unreadCount });
            }

            await storageTransactions.run(async () => {
                const accountSessions = getAccountSessions();
                const latestSession = getSessionData();
                const current = accountSessions[target.key];
                const credentials = current || (target.key === 'default' ? latestSession : null);
                if (!credentials || credentials.revoked || credentials.utk !== target.utk || credentials.cookies !== target.cookies) return;
                const messages = getMessages();
                let metadataChanged = false;
                const candidate = messages.map(m => {
                    const info = peersToCheck.get(m.peerId);
                    const ownerMatches = m.owner === target.key || (target.key === 'default' && !m.owner);
                    if (!info || !ownerMatches) return m;
                    let next = m;
                    if (info.name && m.name === ('مستخدم ' + m.peerId)) {
                        next = { ...next, name: info.name };
                        metadataChanged = true;
                    }
                    if (info.avatar && m.avatar === 'default_images/avatar/default_avatar.png') {
                        next = { ...next, avatar: info.avatar };
                        metadataChanged = true;
                    }
                    return next;
                });
                if (metadataChanged && typeof saveJsonAsync === 'function' && messagesFile) {
                    if (await saveJsonAsync(messagesFile, candidate)) {
                        setMessages(candidate);
                    }
                }

                for (const [, info] of peersToCheck.entries()) {
                    if (info.unreadCount > 0) {
                        lastPollStats.lastUnreadFound = info.unreadCount;
                        console.log('[Cloud Poller] Private update detected (contact metadata omitted)');

                        const sockEntry = accountSockets.get(target.key);
                        if (!sockEntry || !sockEntry.connected || !sockEntry.socket || !sockEntry.socket.connected) {
                            console.log(`[Cloud Poller:${target.key}] Socket dropped while unread messages pending. Force-reconnecting ${target.key} immediately...`);
                            connectAccountSocket(target.key, target.cookies, target.utk, target.userAgent);
                        } else if (sockEntry.socket && typeof sockEntry.socket.emit === 'function') {
                            try { sockEntry.socket.emit('ping'); } catch (_) {}
                        }
                    }
                }
            });
            return true;
        } catch (err) {
            lastPollStats.lastError = err.message;
            console.warn(`[Cloud Poller:${target.key}] Polling cycle error:`, err.message);
            return false;
        }
    }

    async function pollArabicChatOnce() {
        if (isGracefulShutdownStarted()) return;
        const targets = await storageTransactions.run(() => {
            const accountSessions = getAccountSessions();
            const sessionData = getSessionData();
            const list = [];
            for (const [k, acc] of Object.entries(accountSessions)) {
                if (acc && !acc.revoked && (acc.cookies || acc.utk)) {
                    list.push({ key: k, cookies: acc.cookies, utk: acc.utk, userAgent: acc.userAgent });
                }
            }
            if (list.length === 0 && sessionData && (sessionData.utk || sessionData.cookies)) {
                list.push({ key: 'default', cookies: sessionData.cookies, utk: sessionData.utk, userAgent: sessionData.userAgent });
            }
            return list;
        });

        if (targets.length === 0) {
            lastPollStats.status = 'no_credentials';
            return;
        }
        if (isPollingActive) return;
        isPollingActive = true;

        try {
            for (const target of targets) {
                const schedule = accountPollSchedule.get(target.key) || { failures: 0, nextAt: 0 };
                if (Date.now() < schedule.nextAt) continue;
                const ok = await pollSingleAccount(target);
                schedule.failures = ok ? 0 : Math.min(schedule.failures + 1, 5);
                const socket = accountSockets.get(target.key);
                const delay = ok ? (socket && socket.connected ? 15000 : 2500)
                    : Math.min(60000, 2500 * Math.pow(2, schedule.failures));
                schedule.nextAt = Date.now() + Math.round(delay * (0.9 + Math.random() * 0.2));
                accountPollSchedule.set(target.key, schedule);
            }
            const active = new Set(targets.map(target => target.key));
            for (const key of accountPollSchedule.keys()) if (!active.has(key)) accountPollSchedule.delete(key);
            for (const [key, heartbeat] of accountHeartbeats) if (!active.has(key) && !heartbeat.pending) accountHeartbeats.delete(key);
        } finally {
            isPollingActive = false;
        }
    }

    function startPollingEngine() {
        if (pollIntervalTimer) timers.clearInterval(pollIntervalTimer);
        if (pollStartTimer) timers.clearTimeout(pollStartTimer);
        if (pollWatchdogTimer) timers.clearInterval(pollWatchdogTimer);
        console.log('[Cloud Poller] Starting account-aware polling scheduler...');
        pollStartTimer = timers.setTimeout(pollArabicChatOnce, 1000);
        pollIntervalTimer = timers.setInterval(pollArabicChatOnce, 2500);

        pollWatchdogTimer = timers.setInterval(storageEvent(() => {
            const sessionData = getSessionData();
            const accountSessions = getAccountSessions();
            const hasSessionCreds = Boolean(sessionData && (sessionData.cookies || sessionData.utk));
            const hasActiveAccounts = Object.values(accountSessions).some(a => !a.revoked && a.cookies && a.utk);
            if (!hasSessionCreds && !hasActiveAccounts) return;
            if (socketConnectingStartedAt && (Date.now() - socketConnectingStartedAt < 15000)) return;

            let hasActiveTarget = false;
            for (const [accKey, acc] of Object.entries(accountSessions)) {
                if (acc && !acc.revoked && acc.cookies && acc.utk) {
                    hasActiveTarget = true;
                    const entry = accountSockets.get(accKey);
                    if (entry && entry.authExpired) continue;
                    const isConnecting = entry && entry.connecting && (Date.now() - (entry.connectingStartedAt || 0) < 12000);
                    if (!isConnecting && (!entry || !entry.connected || !entry.socket || !entry.socket.connected)) {
                        console.log(`[Socket Watchdog] Socket dropped or idle for account ${accKey}. Reconnecting account ${accKey}...`);
                        connectAccountSocket(accKey, acc.cookies, acc.utk, acc.userAgent);
                    }
                }
            }

            if (!hasActiveTarget && sessionData && sessionData.cookies && sessionData.utk) {
                const stableId = extractStableAccountId(sessionData.cookies, sessionData.utk, storedSessionIdentity(sessionData)) || 'default_owner';
                const entry = accountSockets.get(stableId);
                if (entry && entry.authExpired) return;
                const isConnecting = entry && entry.connecting && (Date.now() - (entry.connectingStartedAt || 0) < 12000);
                if (!isConnecting && (!entry || !entry.connected || !entry.socket || !entry.socket.connected)) {
                    console.log(`[Socket Watchdog] Fallback socket dropped or idle for ${stableId}. Reconnecting...`);
                    connectAccountSocket(stableId, sessionData.cookies, sessionData.utk, sessionData.userAgent);
                }
            }
        }), 3000);
    }

    function stopPollingEngine() {
        if (pollStartTimer) timers.clearTimeout(pollStartTimer);
        if (pollIntervalTimer) timers.clearInterval(pollIntervalTimer);
        if (pollWatchdogTimer) timers.clearInterval(pollWatchdogTimer);
        for (const entry of accountSockets.values()) {
            try { if (entry && entry.socket) entry.socket.disconnect(); } catch (_) {}
        }
    }

    function clearLegacySocket() {
        if (chatSocket) {
            try { chatSocket.disconnect(); } catch (_) {}
            chatSocket = null;
        }
        socketConnected = false;
    }

    function getStatus() {
        return {
            socketConnected,
            lastConnectedTime,
            lastError,
            lastPollStats
        };
    }

    return {
        accountSockets,
        disconnectAccountSocket,
        connectAccountSocket,
        initChatSocket,
        pollArabicChatOnce,
        startPollingEngine,
        stopPollingEngine,
        clearLegacySocket,
        getStatus
    };
}

module.exports = { createSocketPollingEngine };
