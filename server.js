const {pmMetadata,nativePmBody}=require('./pm-metadata');
const express = require('express');
const cors = require('cors');
const fs = require('fs');
const path = require('path');
const { timingSafeEqual } = require('crypto');
const { io } = require('socket.io-client');
require('dotenv').config();
const { createStorageCodec } = require('./storage-codec');
const { createRequestBudget } = require('./request-budget');
const { createCorsOriginChecker } = require('./cors-policy');
const { createAtomicJsonStore, createStorageTransactions } = require('./atomic-json-store');
const { renderDashboardHtml } = require('./dashboard-html');
const { createAuthMiddleware } = require('./auth-policy');
const {
    extractExplicitUserId,
    areCookiesEquivalent,
    extractStableAccountId,
    storedSessionIdentity,
    generateRecoveryKey,
    stripHtml,
    getCompositeMessageKey,
    isDuplicateMessage
} = require('./session-utils');
const { createSocketPollingEngine } = require('./socket-polling');
const { registerMessageRoutes } = require('./message-routes');
const { registerSessionRoutes } = require('./session-routes');
const storageCodec = createStorageCodec(process.env.GHOST_STORAGE_KEY || '');
const storageTransactions = createStorageTransactions();
let runtimeStorage = null;
const startupStorageTasks = [];
async function saveJsonAsync(file, value) {
    try {
        if (fatalExitScheduled) throw Object.assign(Error('Storage is unavailable pending restart'), { code: 'COMMIT_UNCERTAIN' });
        if (!runtimeStorage) runtimeStorage = createAtomicJsonStore(process.env.GHOST_STORAGE_KEY || '');
        return await runtimeStorage.write(file, value);
    } catch (error) {
        console.error('[Storage] Atomic write failed:', error.message);
        if (error.code === 'COMMIT_UNCERTAIN') {
            scheduleFatalExit('Storage outcome uncertain; restart required', error);
            throw error;
        }
        return false;
    }
}
function storageRoute(handler) {
    return (req, res, next) => storageTransactions.run(() => {
        if (fatalExitScheduled) throw Error('Storage unavailable pending restart');
        return handler(req, res, next);
    }).catch(error => {
        console.error('[Storage] Request failed:', error.message);
        if (!res.headersSent) res.status(500).json({ ok: false, error: 'Storage operation failed' });
    });
}
function storageEvent(handler) {
    return (...args) => storageTransactions.run(() => {
        if (fatalExitScheduled) throw Error('Storage unavailable pending restart');
        return handler(...args);
    }).catch(error => {
        console.error('[Storage] Background operation failed:', error.message);
    });
}

// A process that reached an uncaught failure may hold partially-mutated state.
// Fail fast so the platform can restart a clean instance instead of serving
// requests from an unknown state.
let fatalExitScheduled = false;
function scheduleFatalExit(kind, error) {
    const message = error && error.message ? error.message : String(error || 'unknown error');
    console.error(`[Process] ${kind}: ${message}`);
    if (fatalExitScheduled) return;
    fatalExitScheduled = true;
    process.exitCode = 1;
    const timer = setTimeout(() => {
        if (typeof process.exit === 'function') process.exit(1);
    }, 100);
    if (timer && typeof timer.unref === 'function') timer.unref();
}
process.on('uncaughtException', (err) => scheduleFatalExit('Uncaught exception', err));
process.on('unhandledRejection', (reason) => scheduleFatalExit('Unhandled rejection', reason));

const app = express();
const PORT = process.env.PORT || 3000;
const GHOST_SECRET = (process.env.GHOST_SECRET || '').trim();
if (!GHOST_SECRET || GHOST_SECRET === 'ghost_secret_2026') {
    console.warn('[SECURITY WARNING] GHOST_SECRET is not configured or uses weak default. Authentication will fail closed until a valid non-default GHOST_SECRET is set.');
}
const SITE_URL = process.env.SITE_URL || 'https://www.arabic.chat';
const SOCKET_PATH = process.env.SOCKET_PATH || '/io/';
const PACKAGED_EXTENSION_ORIGIN = 'chrome-extension://jcjomphigiocbjjkpfilpmkpcoghabii';
const ALLOWED_ORIGINS = new Set(
    String(process.env.ALLOWED_ORIGINS || `${SITE_URL},https://arabic.chat,https://www.arabic.chat,${PACKAGED_EXTENSION_ORIGIN}`)
        .split(',').map(v => v.trim()).filter(Boolean)
);

// Ensure data folder exists (configurable via DATA_DIR for persistent volume mounts e.g. /data on Render)
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
if (!fs.existsSync(DATA_DIR)) {
    fs.mkdirSync(DATA_DIR, { recursive: true });
}

const MESSAGES_FILE = path.join(DATA_DIR, 'messages.json');
const SESSION_FILE = path.join(DATA_DIR, 'session.json');
const ACCOUNTS_FILE = path.join(DATA_DIR, 'accounts.json');
const TRANSACTION_FILE = path.join(DATA_DIR, 'transaction.json');
const DELETION_CUTOFFS_FILE = path.join(DATA_DIR, 'deletion_cutoffs.json');
const DEVICE_CURSORS_FILE = path.join(DATA_DIR, 'device_cursors.json');
const EPOCH_FILE = path.join(DATA_DIR, 'epoch.json');
const PID_FILE = path.join(__dirname, 'server.pid');

let storageHealth = { ok: true, error: null, lastIncident: null };

try {
    fs.writeFileSync(PID_FILE, String(process.pid));
} catch (e) {}

process.on('exit', () => {
    try { if (fs.existsSync(PID_FILE)) fs.unlinkSync(PID_FILE); } catch (e) {}
});

// In-Memory Ring Buffer for Logs
const serverLogs = [];
function addLog(msg) {
    const timestamp = new Date().toISOString().substring(11, 19);
    const line = `[${timestamp}] ${msg}`;
    console.log(line);
    serverLogs.push(line);
    if (serverLogs.length > 250) serverLogs.shift();
}

// Helper to load/save JSON
function loadJson(file, defVal) {
    try {
        if (fs.existsSync(file)) {
            const data = fs.readFileSync(file, 'utf8');
            return storageCodec.decode(path.basename(file), data);
        }
    } catch (e) {
        console.error(`[Storage] CRITICAL: Failed to parse ${file}: ${e.message}. Preserving original file to avoid data loss.`);
        try {
            const backup = `${file}.corrupt.${Date.now()}`;
            fs.copyFileSync(file, backup);
            console.warn(`[Storage] Corrupt file backed up to ${backup}`);
        } catch (bErr) {}
        // A bad key or corrupt file must never boot an empty store which could
        // subsequently overwrite the user's original data.
        throw new Error('Stored data could not be authenticated or parsed; startup aborted');
    }
    return defVal;
}

// Synchronous startup recovery only, before accepting requests or sockets.
// All runtime JSON persistence uses saveJsonAsync under storageTransactions.
function saveJson(file, data) {
    let tmpFile = null;
    try {
        const dir = path.dirname(file);
        if (!fs.existsSync(dir)) {
            fs.mkdirSync(dir, { recursive: true });
        }
        tmpFile = path.join(dir, `.tmp_${path.basename(file)}_${Date.now()}_${Math.random().toString(36).substr(2, 5)}`);
        fs.writeFileSync(tmpFile, storageCodec.encode(path.basename(file), data), { encoding: 'utf8', mode: 0o600 });
        fs.renameSync(tmpFile, file);
        return true;
    } catch (e) {
        if (tmpFile) {
            try { if (fs.existsSync(tmpFile)) fs.unlinkSync(tmpFile); } catch (uErr) {}
        }
        console.error(`[Storage] Failed to write ${file}:`, e.message);
        return false;
    }
}

// Message Retention Policy: per-account retention protects accounts from mutual eviction
const DEFAULT_MAX_MESSAGES_PER_ACCOUNT = 5000;
const MAX_MESSAGES_PER_ACCOUNT = parseInt(process.env.GHOST_MAX_MESSAGES_PER_ACCOUNT || process.env.GHOST_MAX_MESSAGES || '', 10) || DEFAULT_MAX_MESSAGES_PER_ACCOUNT;

function applyRetentionPolicy(candidateMessages) {
    if (!Array.isArray(candidateMessages)) return [];
    // Group messages by owner so high volume in one account never purges another account's messages
    const byOwner = new Map();
    candidateMessages.forEach(m => {
        const owner = m.owner || 'default';
        if (!byOwner.has(owner)) byOwner.set(owner, []);
        byOwner.get(owner).push(m);
    });

    const finalMessages = [];
    byOwner.forEach((ownerMsgs, owner) => {
        if (ownerMsgs.length > MAX_MESSAGES_PER_ACCOUNT) {
            const dropCount = ownerMsgs.length - MAX_MESSAGES_PER_ACCOUNT;
            const kept = ownerMsgs.slice(-MAX_MESSAGES_PER_ACCOUNT);
            finalMessages.push(...kept);
            const line = `[RetentionPolicy] Account [${owner}] reached retention capacity (${ownerMsgs.length}/${MAX_MESSAGES_PER_ACCOUNT}). Trimmed ${dropCount} oldest message(s) under per-account FIFO policy.`;
            addLog(line);
            console.warn(line);
        } else {
            finalMessages.push(...ownerMsgs);
        }
    });

    return finalMessages;
}

let messages = loadJson(MESSAGES_FILE, []);
let deletionCutoffs = loadJson(DELETION_CUTOFFS_FILE, {});
let deviceCursors = loadJson(DEVICE_CURSORS_FILE, {});

let epochData = loadJson(EPOCH_FILE, null);
if (!epochData || !epochData.epoch) {
    epochData = { epoch: Date.now() };
    saveJson(EPOCH_FILE, epochData);
}
const SERVER_EPOCH = epochData.epoch;

// Dedicated persistent sequence storage independent of message retention/pruning
const OWNER_SEQUENCES_FILE = path.join(DATA_DIR, 'owner_sequences.json');
let ownerSeqCounters = loadJson(OWNER_SEQUENCES_FILE, {});
if (!ownerSeqCounters || typeof ownerSeqCounters !== 'object') {
    ownerSeqCounters = {};
}

let messagesUpdatedWithSeq = false;
if (Array.isArray(messages)) {
    messages.forEach(m => {
        const owner = m.owner || 'default';
        if (!ownerSeqCounters[owner]) ownerSeqCounters[owner] = 0;
        if (typeof m.seq === 'number' && Number.isFinite(m.seq)) {
            if (m.seq > ownerSeqCounters[owner]) {
                ownerSeqCounters[owner] = m.seq;
            }
        }
    });
    messages.forEach(m => {
        const owner = m.owner || 'default';
        if (typeof m.seq !== 'number' || !Number.isFinite(m.seq)) {
            ownerSeqCounters[owner] = (ownerSeqCounters[owner] || 0) + 1;
            m.seq = ownerSeqCounters[owner];
            messagesUpdatedWithSeq = true;
        }
    });
    if (messagesUpdatedWithSeq) {
        saveJson(MESSAGES_FILE, messages);
    }
    saveJson(OWNER_SEQUENCES_FILE, ownerSeqCounters);
}

// Purge any cross-peer duplicate messages for the same owner from cloud persistence
if (Array.isArray(messages)) {
    const ownerPeerMessageCounts = new Map();
    messages.forEach(m => {
        const key = `${m.owner || 'default'}:${m.peerId}`;
        ownerPeerMessageCounts.set(key, (ownerPeerMessageCounts.get(key) || 0) + 1);
    });

    const claimedMessageOwners = new Map();
    const sortedCandidateMsgs = [...messages].sort((a, b) => {
        const countA = ownerPeerMessageCounts.get(`${a.owner || 'default'}:${a.peerId}`) || 0;
        const countB = ownerPeerMessageCounts.get(`${b.owner || 'default'}:${b.peerId}`) || 0;
        return countB - countA;
    });

    const dedupedMessages = [];
    let crossPeerPurged = 0;
    sortedCandidateMsgs.forEach(m => {
        if (!m || !m.id) {
            dedupedMessages.push(m);
            return;
        }
        const sId = String(m.id);
        const isGeneric = sId === '0' || sId === 'undefined' || sId === 'null' || sId.startsWith('msg_sent_') || sId.startsWith('msg_in_');
        if (isGeneric) {
            dedupedMessages.push(m);
            return;
        }
        const claimKey = `${m.owner || 'default'}:${sId}`;
        const existingClaimPeer = claimedMessageOwners.get(claimKey);
        if (!existingClaimPeer) {
            claimedMessageOwners.set(claimKey, m.peerId);
            dedupedMessages.push(m);
        } else if (existingClaimPeer === m.peerId) {
            dedupedMessages.push(m);
        } else {
            crossPeerPurged++;
            console.warn(`[Cloud Deduplication] Purged leaked cross-peer message ${sId} from peer ${m.peerId} (claimed by peer ${existingClaimPeer})`);
        }
    });

    if (crossPeerPurged > 0) {
        messages = dedupedMessages;
        saveJson(MESSAGES_FILE, messages);
        console.log(`[Cloud Deduplication] Total ${crossPeerPurged} cross-peer leaked messages purged from cloud storage.`);
    }
}

async function nextOwnerSeq(owner) {
    const key = owner || 'default';
    const next = (ownerSeqCounters[key] || 0) + 1;
    const candidate = Object.assign({}, ownerSeqCounters, { [key]: next });
    if (!await saveJsonAsync(OWNER_SEQUENCES_FILE, candidate)) {
        throw new Error('Sequence persistence failed');
    }
    ownerSeqCounters = candidate;
    return next;
}

async function rollbackOwnerSeq(previousCounters) {
    if (!previousCounters || typeof previousCounters !== 'object') return false;
    const saved = await saveJsonAsync(OWNER_SEQUENCES_FILE, previousCounters).catch(() => false);
    if (saved) ownerSeqCounters = previousCounters;
    return Boolean(saved);
}

function isPeerTombstoned(owner, peerId, timestamp) {
    if (!owner || !peerId) return false;
    const key = `${owner}:${peerId}`;
    const cutoff = Number(deletionCutoffs[key] || 0);
    if (cutoff > 0 && Number(timestamp || 0) <= cutoff) {
        return true;
    }
    return false;
}

async function recordIncomingToPendingTransaction(item) {
    if (!item || !item.id) return;
    try {
        if (fs.existsSync(TRANSACTION_FILE)) {
            const tx = loadJson(TRANSACTION_FILE, null);
            if (tx && tx.status && tx.status !== 'committed' && tx.previous && Array.isArray(tx.previous.messages)) {
                const itemComposite = getCompositeMessageKey(item);
                const existingIdx = tx.previous.messages.findIndex(m =>
                    m && (
                        (itemComposite && getCompositeMessageKey(m) === itemComposite) ||
                        (String(m.owner || '') === String(item.owner || '') &&
                         String(m.peerId || '') === String(item.peerId || '') &&
                         (!m.type || !item.type || m.type === item.type) &&
                         String(m.id) === String(item.id))
                    )
                );
                if (existingIdx >= 0) {
                    tx.previous.messages[existingIdx] = item;
                } else {
                    tx.previous.messages.push(item);
                }
                if (!await saveJsonAsync(TRANSACTION_FILE, tx)) {
                    throw Error('Unable to preserve message in pending transaction journal');
                }
            }
        }
    } catch (error) {
        scheduleFatalExit('Pending transaction journal update failed', error);
        throw error;
    }
}

function reconcileRecoveredMessagesList(previousJournalMessages, currentDiskMessages) {
    const cutoffs = loadJson(DELETION_CUTOFFS_FILE, deletionCutoffs || {});
    function isTombstonedRecovery(m) {
        if (!m || !m.owner || !m.peerId) return false;
        const key = `${m.owner}:${m.peerId}`;
        const cutoff = Number(cutoffs[key] || 0);
        return cutoff > 0 && Number(m.timestamp || 0) <= cutoff;
    }

    const mergedMessagesMap = new Map();
    for (const m of (currentDiskMessages || [])) {
        if (m && !isTombstonedRecovery(m)) {
            const k = getCompositeMessageKey(m);
            if (k) mergedMessagesMap.set(k, m);
        }
    }
    for (const m of (previousJournalMessages || [])) {
        if (m && !isTombstonedRecovery(m)) {
            const k = getCompositeMessageKey(m);
            if (k && !mergedMessagesMap.has(k)) {
                mergedMessagesMap.set(k, m);
            }
        }
    }
    return applyRetentionPolicy(Array.from(mergedMessagesMap.values()));
}

let sessionData = loadJson(SESSION_FILE, {
    cookies: process.env.GHOST_COOKIES || '',
    utk: process.env.GHOST_UTK || '',
    userAgent: process.env.GHOST_USER_AGENT || 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36',
    lastUpdated: null
});

if (!sessionData.cookies && process.env.GHOST_COOKIES) {
    sessionData.cookies = process.env.GHOST_COOKIES;
}
if (!sessionData.utk && process.env.GHOST_UTK) {
    sessionData.utk = process.env.GHOST_UTK;
}

async function reconcileOwnerSequenceHorizons() {
    const candidate = Object.assign({}, ownerSeqCounters);
    for (const [key, acc] of Object.entries(accountSessions)) {
        for (const legacy of (acc.legacyKeys || [])) {
            candidate[key] = Math.max(Number(candidate[key]) || 0, Number(candidate[legacy]) || 0);
        }
    }
    for (const message of messages) {
        if (message.owner && Number.isSafeInteger(message.seq) && message.seq >= 0) {
            candidate[message.owner] = Math.max(Number(candidate[message.owner]) || 0, message.seq);
        }
    }
    if (JSON.stringify(candidate) === JSON.stringify(ownerSeqCounters)) return true;
    if (!await saveJsonAsync(OWNER_SEQUENCES_FILE, candidate)) return false;
    ownerSeqCounters = candidate;
    return true;
}

// Account Sessions Registry (for multi-tenant and concurrent client session isolation)
let accountSessions = loadJson(ACCOUNTS_FILE, {});

// 1. Transaction Journal Recovery on Startup (restores pre-transaction consistent state if a crash or rollback failure occurred)
try {
    if (fs.existsSync(TRANSACTION_FILE)) {
        const tx = loadJson(TRANSACTION_FILE, null);
        if (tx && tx.status && tx.status !== 'committed' && tx.previous) {
            console.warn(`[Startup Recovery] Uncommitted transaction ${tx.id} (${tx.status}) detected. Reconciling disk files...`);
            let allRestored = true;
            let recoveryError = null;
            if (tx.previous.deletionCutoffs) {
                if (saveJson(DELETION_CUTOFFS_FILE, tx.previous.deletionCutoffs)) deletionCutoffs = tx.previous.deletionCutoffs;
                else { allRestored = false; recoveryError = 'Failed to restore deletion_cutoffs.json'; }
            }
            if (tx.previous.accounts) {
                if (saveJson(ACCOUNTS_FILE, tx.previous.accounts)) accountSessions = tx.previous.accounts;
                else { allRestored = false; recoveryError = (recoveryError ? recoveryError + '; ' : '') + 'Failed to restore accounts.json'; }
            }
            if (tx.previous.messages) {
                const currentDiskMessages = loadJson(MESSAGES_FILE, messages || []);
                const mergedMessages = reconcileRecoveredMessagesList(tx.previous.messages, currentDiskMessages);
                if (saveJson(MESSAGES_FILE, mergedMessages)) messages = mergedMessages;
                else { allRestored = false; recoveryError = (recoveryError ? recoveryError + '; ' : '') + 'Failed to restore messages.json'; }
            }
            if (tx.previous.session) {
                if (saveJson(SESSION_FILE, tx.previous.session)) sessionData = tx.previous.session;
                else { allRestored = false; recoveryError = (recoveryError ? recoveryError + '; ' : '') + 'Failed to restore session.json'; }
            }
            if (allRestored) {
                let verified = true;
                if (tx.previous.accounts && !loadJson(ACCOUNTS_FILE, null)) verified = false;
                if (tx.previous.messages && !loadJson(MESSAGES_FILE, null)) verified = false;
                if (tx.previous.session && !loadJson(SESSION_FILE, null)) verified = false;
                if (verified) {
                    console.log(`[Startup Recovery] Successfully reconciled all files for transaction ${tx.id}. Clearing journal.`);
                    try { fs.unlinkSync(TRANSACTION_FILE); } catch (_) {}
                    storageHealth = { ok: true, error: null, lastIncident: null };
                } else {
                    allRestored = false;
                    recoveryError = 'Post-recovery file verification failed';
                }
            }
            if (!allRestored) {
                console.error(`[Startup Recovery] Recovery incomplete: ${recoveryError}. Retaining ${TRANSACTION_FILE} for retry.`);
                storageHealth = { ok: false, error: `Startup recovery incomplete: ${recoveryError}`, lastIncident: new Date().toISOString() };
            }
        } else if (tx && tx.status === 'committed') {
            try { fs.unlinkSync(TRANSACTION_FILE); } catch (_) {}
        }
    }
} catch (txErr) {
    console.error('[Startup Recovery] Transaction recovery error:', txErr.message);
    storageHealth = { ok: false, error: `Startup recovery exception: ${txErr.message}`, lastIncident: new Date().toISOString() };
}

// 2. Legacy Raw PHPSESSID/utk Key Migration to Safe Hashes
let accountsMigrated = false;
let messagesMigrated = false;
if (accountSessions && typeof accountSessions === 'object' && Object.keys(accountSessions).length > 0) {
    const keyMap = new Map(); // oldRawKey -> canonicalSafeKey
    for (const [key, acc] of Object.entries(accountSessions)) {
        if (!acc) continue;
        const canonical = extractStableAccountId(acc.cookies, acc.utk, storedSessionIdentity(acc)) || acc.accountKey;
        if (!canonical) continue;
        if (!Array.isArray(acc.legacyKeys)) acc.legacyKeys = [];

        // 1. If key in accountSessions is legacy, re-key to canonical and preserve old key in legacyKeys
        if (canonical !== key) {
            console.log(`[Startup Migration] Migrating legacy account key from "${key.slice(0, 10)}..." to "${canonical}"`);
            keyMap.set(key, canonical);
            acc.accountKey = canonical;
            if (!acc.legacyKeys.includes(key)) acc.legacyKeys.push(key);
            accountSessions[canonical] = acc;
            delete accountSessions[key];
            accountsMigrated = true;
        }

        // 2. Register all known legacyKeys so message migration remains repeatable across restarts
        for (const lk of acc.legacyKeys) {
            if (lk && lk !== canonical) {
                keyMap.set(lk, canonical);
            }
        }

        // 3. Register raw PHPSESSID if present in cookies
        const phpMatch = (acc.cookies || '').match(/PHPSESSID=([^;]+)/i);
        if (phpMatch && phpMatch[1]) {
            const rawPhp = phpMatch[1].trim();
            if (rawPhp && rawPhp !== canonical) {
                keyMap.set(rawPhp, canonical);
                if (!acc.legacyKeys.includes(rawPhp)) {
                    acc.legacyKeys.push(rawPhp);
                    accountsMigrated = true;
                }
            }
        }

        // 4. Register raw utk / utks / historicUtks
        if (acc.utk && acc.utk !== canonical) {
            keyMap.set(acc.utk, canonical);
        }
        if (Array.isArray(acc.utks)) {
            for (const u of acc.utks) {
                if (u && u !== canonical) keyMap.set(u, canonical);
            }
        }
        if (Array.isArray(acc.historicUtks)) {
            for (const hu of acc.historicUtks) {
                if (hu && hu !== canonical) keyMap.set(hu, canonical);
            }
        }
    }

    if (keyMap.size > 0 && Array.isArray(messages)) {
        messages.forEach(m => {
            if (m && m.owner && keyMap.has(m.owner)) {
                const targetOwner = keyMap.get(m.owner);
                if (m.owner !== targetOwner) {
                    m.owner = targetOwner;
                    messagesMigrated = true;
                }
            }
        });
    }

    let migrationSaveFailed = false;
    if (accountsMigrated) {
        if (!saveJson(ACCOUNTS_FILE, accountSessions)) {
            migrationSaveFailed = true;
            console.error('[Startup Migration] Failed to persist migrated accounts.json');
        }
    }
    if (messagesMigrated) {
        if (!saveJson(MESSAGES_FILE, messages)) {
            migrationSaveFailed = true;
            console.error('[Startup Migration] Failed to persist migrated messages.json');
        }
    }
    if (migrationSaveFailed) {
        storageHealth = {
            ok: false,
            error: 'Startup migration persistence failure: unable to fully write accounts or messages to disk',
            lastIncident: new Date().toISOString()
        };
    }
}


startupStorageTasks.push(reconcileOwnerSequenceHorizons().then(saved => {
    if (!saved) storageHealth = { ok: false, error: 'Owner sequence reconciliation persistence failure', lastIncident: new Date().toISOString() };
}));

async function commitAccountIdentity(key, value) {
    const candidate = Object.assign({}, accountSessions, { [key]: value });
    if (!await saveJsonAsync(ACCOUNTS_FILE, candidate)) throw Error('Account identity persistence failed');
    accountSessions = candidate;
}
async function enrollAccountToken(key, token, includeHistoric = false) {
    const account = accountSessions[key];
    const tokens = Array.isArray(account.utks) ? account.utks : [account.utk].filter(Boolean);
    if (tokens.includes(token)) return;
    const candidate = Object.assign({}, account, { utks: [...tokens, token] });
    if (includeHistoric) {
        const historic = Array.isArray(account.historicUtks) ? account.historicUtks : [];
        candidate.historicUtks = historic.includes(token) ? historic.slice() : [...historic, token];
    }
    await commitAccountIdentity(key, candidate);
}
// 3. Startup reconciliation: Ensure bidirectional sync between sessionData and accountSessions
async function ensureSessionDataInAccounts() {
    if (sessionData && (sessionData.utk || sessionData.cookies)) {
        const stableId = extractStableAccountId(sessionData.cookies, sessionData.utk, storedSessionIdentity(sessionData)) || 'default_owner';
        if (!accountSessions[stableId]) {
            const candidate = {
                accountKey: stableId,
                userId: storedSessionIdentity(sessionData),
                cookies: sessionData.cookies || '',
                utk: sessionData.utk || '',
                userAgent: sessionData.userAgent || '',
                utks: [sessionData.utk].filter(Boolean),
                historicUtks: [sessionData.utk].filter(Boolean),
                lastUpdated: sessionData.lastUpdated || new Date().toISOString()
            };
            await commitAccountIdentity(stableId, candidate);
        } else {
            if (sessionData.utk && Array.isArray(accountSessions[stableId].utks) && !accountSessions[stableId].utks.includes(sessionData.utk)) {
                await enrollAccountToken(stableId, sessionData.utk);
            }
        }
    }
}

if (accountSessions && typeof accountSessions === 'object' && Object.keys(accountSessions).length > 0) {
    const currentSessionKey = extractStableAccountId(sessionData.cookies, sessionData.utk, storedSessionIdentity(sessionData));
    const activeAccounts = Object.values(accountSessions).filter(acc => acc && !acc.revoked && (acc.cookies || acc.utk));

    // If sessionData points to an uncommitted/orphaned account not in accountSessions:
    if (currentSessionKey && (!accountSessions[currentSessionKey] || accountSessions[currentSessionKey].revoked)) {
        console.warn(`[Startup] Detected orphaned session for ${currentSessionKey}. Reconciling with accounts.json...`);
        if (activeAccounts.length > 0) {
            sessionData.cookies = activeAccounts[0].cookies || '';
            sessionData.utk = activeAccounts[0].utk || '';
            sessionData.userAgent = activeAccounts[0].userAgent || '';
            sessionData.lastUpdated = activeAccounts[0].lastUpdated || new Date().toISOString();
        } else {
            sessionData.cookies = '';
            sessionData.utk = '';
        }
        saveJson(SESSION_FILE, sessionData);
    } else if ((!sessionData.cookies || !sessionData.utk) && activeAccounts.length > 0) {
        if (!sessionData.cookies && activeAccounts[0].cookies) sessionData.cookies = activeAccounts[0].cookies;
        if (!sessionData.utk && activeAccounts[0].utk) sessionData.utk = activeAccounts[0].utk;
        if (!sessionData.userAgent && activeAccounts[0].userAgent) sessionData.userAgent = activeAccounts[0].userAgent;
    }
} else {
    startupStorageTasks.push(ensureSessionDataInAccounts());
}

function getAdminRecoveryKey() {
    return (process.env.GHOST_ADMIN_KEY || process.env.GHOST_RECOVERY_KEY || '').trim();
}

function hasRegisteredAccounts() {
    for (const acc of Object.values(accountSessions)) {
        if (acc && !acc.revoked && ((acc.utks && acc.utks.length > 0) || acc.utk || acc.cookies)) return true;
    }
    if (sessionData && (sessionData.utk || sessionData.cookies)) return true;
    return false;
}

async function getOwnerId(req) {
    (await ensureSessionDataInAccounts());
    const activeEntries = Object.entries(accountSessions).filter(([k, acc]) => acc && !acc.revoked);
    const activeKeys = activeEntries.map(([k]) => k);

    // 1. Authenticated client context via request headers, body, or query
    if (req) {
        const headers = req.headers || {};
        const isMasterAuthed = checkAuth(req);
        const clientToken = headers['x-ghost-token'] || (req.body && (req.body.sessionToken || req.body.token));
        const explicitUserId = headers['x-ghost-user-id'] || (req.body && req.body.userId);
        const explicitAccountKey = headers['x-ghost-account-key'] || (req.body && req.body.accountKey);

        // 1. If clientToken is provided, resolve owner strictly via clientToken first!
        if (clientToken && typeof clientToken === 'string') {
            const cleanToken = clientToken.trim();
            let tokenOwnerKey = null;

            if (accountSessions[cleanToken] && !accountSessions[cleanToken].revoked) {
                tokenOwnerKey = cleanToken;
            } else {
                for (const [key, acc] of activeEntries) {
                    if (key === cleanToken ||
                        acc.accountKey === cleanToken ||
                        acc.utk === cleanToken || 
                        (Array.isArray(acc.utks) && acc.utks.includes(cleanToken)) ||
                        (acc.userId && String(acc.userId) === cleanToken) ||
                        (extractExplicitUserId(acc.cookies) === cleanToken)) {
                        tokenOwnerKey = key;
                        break;
                    }
                }
            }

            if (!tokenOwnerKey && sessionData && sessionData.utk && (sessionData.utk === cleanToken || extractStableAccountId(sessionData.cookies, sessionData.utk, storedSessionIdentity(sessionData)) === cleanToken)) {
                tokenOwnerKey = extractStableAccountId(sessionData.cookies, sessionData.utk, storedSessionIdentity(sessionData)) || 'default_owner';
            }

            if (tokenOwnerKey) {
                // If explicit account key or user ID is also sent, it MUST match tokenOwnerKey to prevent cross-account leakage (unless master authenticated with secret)
                if (explicitAccountKey && String(explicitAccountKey) !== String(tokenOwnerKey)) {
                    if (!isMasterAuthed) {
                        return 'unauthorized_token_mismatch';
                    }
                }
                if (explicitUserId) {
                    const acc = accountSessions[tokenOwnerKey];
                    const accUid = acc ? (acc.userId || extractExplicitUserId(acc.cookies)) : null;
                    if (accUid && String(accUid) !== String(explicitUserId).trim()) {
                        if (!isMasterAuthed) {
                            return 'unauthorized_token_mismatch';
                        }
                    }
                }
                return tokenOwnerKey;
            }

            // If explicit account key or user ID is sent and caller is master-authenticated, bind to THAT specified account!
            if (isMasterAuthed) {
                if (explicitAccountKey && accountSessions[explicitAccountKey] && !accountSessions[explicitAccountKey].revoked) {
                    const targetAcc = accountSessions[explicitAccountKey];
                    if (targetAcc && cleanToken && !cleanToken.startsWith('unauthorized_')) {
                        await enrollAccountToken(explicitAccountKey, cleanToken);
                    }
                    return explicitAccountKey;
                }
                if (explicitUserId) {
                    const cleanUid = String(explicitUserId).trim();
                    for (const [key, acc] of activeEntries) {
                        const accUid = acc.userId || extractExplicitUserId(acc.cookies);
                        if (accUid && String(accUid) === cleanUid) {
                            if (cleanToken && !cleanToken.startsWith('unauthorized_')) {
                                await enrollAccountToken(key, cleanToken);
                            }
                            return key;
                        }
                    }
                }
            }

            // Single Account / Single Tenant fallback: If only 1 account exists, auto-associate the token ONLY if caller is master-authenticated
            if (activeKeys.length === 1 && isMasterAuthed) {
                const singleKey = activeKeys[0];
                const singleAcc = accountSessions[singleKey];
                if (singleAcc && cleanToken && !cleanToken.startsWith('unauthorized_')) {
                    await enrollAccountToken(singleKey, cleanToken, true);
                }
                return singleKey;
            }

            // In multi-account mode, do NOT blindly bind unknown tokens to activeKeys[0] without explicit selector!
            return 'unauthorized_token_' + cleanToken.replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 16);
        }

        // 2. When NO clientToken is provided, only allow explicit selectors if request is master-authenticated!
        if (isMasterAuthed) {
            if (explicitAccountKey && accountSessions[explicitAccountKey] && !accountSessions[explicitAccountKey].revoked) {
                return explicitAccountKey;
            }
            if (explicitUserId) {
                const cleanUid = String(explicitUserId).trim();
                for (const [key, acc] of activeEntries) {
                    const accUid = acc.userId || extractExplicitUserId(acc.cookies);
                    if (accUid && String(accUid) === cleanUid) {
                        return key;
                    }
                }
            }
        }

        // x-ghost-session header without secret token is explicitly rejected to prevent forgery
        if (headers['x-ghost-session'] && !isMasterAuthed) {
            return 'unauthorized_forged_session';
        }

        // Master-authenticated request with no token: default to active account
        if (isMasterAuthed && activeKeys.length > 0) {
            return activeKeys[0];
        }

        // If no token is passed and exactly 1 active account exists, return it!
        if (activeKeys.length === 1) {
            return activeKeys[0];
        }

        if (hasRegisteredAccounts()) {
            return 'unauthorized_missing_token';
        }

        return 'default_owner';
    }

    // 2. Default to active sessionData on the server ONLY for internal background operations
    if (sessionData) {
        const stableId = extractStableAccountId(sessionData.cookies, sessionData.utk, storedSessionIdentity(sessionData));
        if (stableId) return stableId;
    }

    if (activeKeys.length === 1) {
        return activeKeys[0];
    }

    return 'default_owner';
}


async function parseIncomingMessage(data, targetOwner = null) {
    if (!data) return null;
    let peerId = String(data.peer || data.target || data.from || data.sender || data.user_id || data.f_user || data.userId || '');
    if (!peerId || peerId === '0') {
        if (data.html) {
            const m = String(data.html).match(/(?:data|data-id|data-user|target)=["']?(\d+)["']?/i);
            if (m && m[1] && m[1] !== '0') peerId = m[1];
        }
    }
    if (!peerId || peerId === '0') {
        console.warn(`[parseIncomingMessage] Dropping message: peerId unresolved. Payload keys:`, Object.keys(data || {}));
        return null;
    }

    let senderName = 'مستخدم ' + peerId;
    let msgText = '';
    let msgHtml = '';
    let avatarSrc = 'default_images/avatar/default_avatar.png';

    if (data.html) {
        msgHtml = String(data.html);

        // Extract name
        const nameMatch = msgHtml.match(/class="[^"]*(?:username|user_name|target_name)[^"]*"[^>]*>([^<]+)</i);
        if (nameMatch && nameMatch[1]) {
            senderName = nameMatch[1].trim();
        }

        // Extract avatar
        const avMatch = msgHtml.match(/<img[^>]*src="([^"]+)"[^>]*class="[^"]*(?:avatar_private|private_avatar)[^"]*"/i) ||
            msgHtml.match(/class="[^"]*(?:avatar_private|private_avatar)[^"]*"[^>]*src="([^"]+)"/i) ||
            (!/\bpm_msg\b/.test(msgHtml) && msgHtml.match(/<img[^>]*src="([^"]+)"/i));
        if (avMatch && avMatch[1]) {
            avatarSrc = avMatch[1];
        }

        // Extract content
        const contentMatch = msgHtml.match(/class="[^"]*(?:target_private|hunter_private|private_content)[^"]*"[^>]*>([\s\S]*?)<\/div>/i);
        let bubbleHtml = contentMatch && contentMatch[1] ? contentMatch[1].trim() : msgHtml;
        bubbleHtml = bubbleHtml.replace(/<span[^>]*class="[^"]*(?:username|user_name|target_name)[^"]*"[^>]*>[\s\S]*?<\/span>/gi, '').trim();
        bubbleHtml = bubbleHtml.replace(/<img[^>]*class="[^"]*(?:avatar_private|private_avatar)[^"]*"[^>]*>/gi, '').trim();
        msgHtml = /\bpm_msg\b/.test(String(data.html)) ? String(data.html) : bubbleHtml;
        msgText = (data.message || data.msg || data.content) ? String(data.message || data.msg || data.content).trim() : stripHtml(msgHtml);
        const nativeBody=nativePmBody(msgHtml);
        if(nativeBody!==null)msgText=stripHtml(nativeBody);
    } else if (data.message || data.msg || data.content) {
        msgText = String(data.message || data.msg || data.content);
        msgHtml = msgText;
    }

    if (!msgText && !msgHtml) {
        if (data.html) {
            msgHtml = String(data.html);
            msgText = stripHtml(msgHtml) || '[محتوى وسائط/صورة]';
        } else {
            return null;
        }
    }

    const htmlId = data.html && String(data.html).match(/<li\b[^>]*\bdata-id\s*=\s*["']?(\d+)/i);
    const explicitId = data.id || data.msg_id || data.message_id;
    const rawId = explicitId && !['0', 'undefined', 'null'].includes(String(explicitId))
        ? explicitId : (htmlId && htmlId[1]);
    const isRealId = rawId && String(rawId) !== '0' && String(rawId) !== 'undefined' && String(rawId) !== 'null';
    const messageId = isRealId ? String(rawId) : ('msg_cloud_' + Date.now() + '_' + Math.random().toString(36).substr(2, 5));
    const timeNow = new Date().toLocaleTimeString('ar-EG', { hour: '2-digit', minute: '2-digit' });

    return {
        ...pmMetadata(data),
        id: messageId,
        peerId: peerId,
        name: senderName,
        avatar: avatarSrc,
        text: msgText || '[رسالة خاصة]',
        html: msgHtml || msgText || '[رسالة خاصة]',
        time: timeNow,
        timestamp: Date.now(),
        type: (data.own || data.is_own || data.hunter || (data.html && /(?:hunter_private|\bpm_own\b)/i.test(String(data.html)))) ? 'sent' : 'received',
        synced: false,
        owner: targetOwner || (await getOwnerId(null))
    };
}

// ==========================================
// Multi-Account Socket Pool & Background HTTP Poller Engine
// ==========================================
const socketPolling = createSocketPollingEngine({
    io,
    fetchImpl: fetch,
    siteUrl: SITE_URL,
    socketPath: SOCKET_PATH,
    messagesFile: MESSAGES_FILE,
    storageEvent,
    storageTransactions,
    addLog,
    getSessionData: () => sessionData,
    getAccountSessions: () => accountSessions,
    getMessages: () => messages,
    setMessages: (next) => { messages = next; },
    isGracefulShutdownStarted: () => gracefulShutdownStarted,
    parseIncomingMessage,
    isPeerTombstoned,
    nextOwnerSeq,
    rollbackOwnerSeq,
    getOwnerSeqCounters: () => ownerSeqCounters,
    setOwnerSeqCounters: (next) => { ownerSeqCounters = next; },
    ownerSequencesFile: OWNER_SEQUENCES_FILE,
    applyRetentionPolicy,
    saveJsonAsync,
    recordIncomingToPendingTransaction,
    persistPrivateDeletion,
    persistPrivateReaction,
    timers: { setTimeout, setInterval, clearTimeout: typeof clearTimeout === 'function' ? clearTimeout : () => {}, clearInterval }
});
const accountSockets = socketPolling.accountSockets;
function disconnectAccountSocket(accKey) { return socketPolling.disconnectAccountSocket(accKey); }
function connectAccountSocket(accKey, cookies, utk, userAgent) { return socketPolling.connectAccountSocket(accKey, cookies, utk, userAgent); }
function pollArabicChatOnce() { return socketPolling.pollArabicChatOnce(); }
function startPollingEngine() { return socketPolling.startPollingEngine(); }

async function persistPrivateDeletion(owner,data) {
    if(!data||(data.v!==undefined&&Number(data.v)!==2)||data.scope!=='all'||
        !/^\d{1,20}$/.test(String(data.id))||!/^\d{1,20}$/.test(String(data.peer)))return false;
    const index=messages.findIndex(m=>String(m.owner)===String(owner)&&m.type==='received'&&
        String(m.id)===String(data.id)&&String(m.peerId)===String(data.peer));
    if(index<0)return false;
    const previous=messages[index];if(previous.sourceDeletedBySender)return true;
    const previousCounters = (typeof ownerSeqCounters !== 'undefined' && ownerSeqCounters) ? { ...ownerSeqCounters } : null;
    const updated={...previous,sourceDeleted:true,sourceDeletedBySender:true,canReact:false,seq:await nextOwnerSeq(owner)};
    const candidate=messages.slice();candidate[index]=updated;
    if(!await saveJsonAsync(MESSAGES_FILE,candidate)){
        if(typeof rollbackOwnerSeq === 'function' && previousCounters) await rollbackOwnerSeq(previousCounters);
        return false;
    }
    messages=candidate;await recordIncomingToPendingTransaction(updated);return true;
}

async function persistPrivateReaction(owner,data) {
    if(!data||(data.v!==undefined&&Number(data.v)!==2)||!/^\d{1,20}$/.test(String(data.id))||!/^\d{1,20}$/.test(String(data.peer))||!Array.isArray(data.list))return false;
    const index=messages.findIndex(m=>String(m.owner)===String(owner)&&String(m.id)===String(data.id)&&String(m.peerId)===String(data.peer));
    if(index<0)return false;
    const previous=messages[index],mine=String(data.by)===String(owner)?data.key:previous.reactionState?.mine;
    const metadata=pmMetadata({reactionState:{list:data.list,mine:mine||null}});
    if(JSON.stringify(metadata.reactionState)===JSON.stringify(previous.reactionState))return true;
    const previousCounters = (typeof ownerSeqCounters !== 'undefined' && ownerSeqCounters) ? { ...ownerSeqCounters } : null;
    const updated={...previous,...metadata,seq:await nextOwnerSeq(owner)};
    const candidate=messages.slice();candidate[index]=updated;
    if(!await saveJsonAsync(MESSAGES_FILE,candidate)){
        if(typeof rollbackOwnerSeq === 'function' && previousCounters) await rollbackOwnerSeq(previousCounters);
        return false;
    }
    messages=candidate;await recordIncomingToPendingTransaction(updated);return true;
}

function initChatSocket() {
    return socketPolling.initChatSocket();
}

// CORS configuration for the chat website, packaged extension, and native clients.
// Requests without Origin are native/server-to-server. Opaque origins stay denied
// unless the deployment explicitly opts in with ALLOW_NULL_ORIGIN=true.
const isAllowedCorsOrigin = createCorsOriginChecker(ALLOWED_ORIGINS, {
    allowNullOrigin: process.env.ALLOW_NULL_ORIGIN === 'true'
});
const corsOptions = {
    origin: function (origin, callback) {
        return callback(null, isAllowedCorsOrigin(origin));
    },
    methods: ['GET', 'POST', 'OPTIONS'],
    allowedHeaders: [
        'Content-Type',
        'Authorization',
        'x-ghost-secret',
        'x-ghost-token',
        'x-ghost-user-id',
        'x-ghost-account-key',
        'x-ghost-device-id',
        'x-ghost-recovery-key',
        'x-ghost-admin-key',
        'x-ghost-session',
        'x-ghost-epoch'
    ],
    exposedHeaders: ['x-ghost-epoch', 'x-ghost-seq'],
    credentials: true,
    maxAge: 86400
};
if (typeof app.set === 'function') app.set('trust proxy', 1);
app.use(cors(corsOptions));

const { checkAuth, requireAuth } = createAuthMiddleware({
    getSecret: () => GHOST_SECRET,
    timingSafeEqual
});

// Middleware
const apiRequestBudget = createRequestBudget();
app.use('/api', (req, res, next) => {
    req.ghostAuthenticated = checkAuth(req);
    apiRequestBudget(req, res, next);
});
app.use('/api/session', express.json({ limit: '64kb' }));
app.use('/api/messages/batch', express.json({ limit: '1mb' }));
app.use('/api/messages/sent', express.json({ limit: '256kb' }));
app.use('/api/messages/incoming', express.json({ limit: '256kb' }));
app.use(express.json({ limit: '256kb' }));
app.use(express.urlencoded({ extended: true, limit: '256kb' }));

// 1. Web Dashboard & Mobile Web Chat App (Home)
app.get('/', (req, res) => {
    res.send(renderDashboardHtml({ socketConnected: socketPolling.getStatus().socketConnected }));
});

// Health check for monitoring and uptime robots
app.get('/api/health', (req, res) => {
    const secretReady = Boolean(GHOST_SECRET && GHOST_SECRET !== 'ghost_secret_2026');
    const transactionPending = fs.existsSync(TRANSACTION_FILE);
    const ready = secretReady && storageHealth.ok && !transactionPending && !fatalExitScheduled;
    res.status(ready ? 200 : 503).json({
        ok: ready,
        status: ready ? 'healthy' : 'degraded',
        uptime: Math.round(process.uptime()),
        service: 'ghost-cloud-relay',
        build: 'relay-security-hardening-20261130',
        checks: {
            secretConfigured: secretReady,
            storageReady: Boolean(storageHealth.ok && !transactionPending && !fatalExitScheduled)
        }
    });
});

// 2. Status API
app.get('/api/status', storageRoute(async (req, res) => {
    const isAuthed = checkAuth(req);
    const sockStatus = socketPolling.getStatus();
    const isAnySocketConnected = accountSockets.size > 0 ? Array.from(accountSockets.values()).some(e => e.connected) : sockStatus.socketConnected;

    // Public health check response: concise, zero-sensitive metadata
    if (!isAuthed) {
        return res.json({
            ok: true,
            status: 'online',
            service: 'ghost-cloud-relay'
        });
    }

    const activeKeys = Object.keys(accountSessions).filter(k => accountSessions[k] && !accountSessions[k].revoked);
    const reqOwner = (await getOwnerId(req));
    let accountConnected = undefined;
    let accountLastError = undefined;
    let accountLastConnectedTime = undefined;
    let accountLastMessageTime = undefined;

    const targetKey = (reqOwner && !reqOwner.startsWith('unauthorized_') && reqOwner !== 'default_owner') 
        ? reqOwner 
        : (activeKeys.length === 1 ? activeKeys[0] : null);

    if (targetKey) {
        const entry = accountSockets.get(targetKey);
        if (entry) {
            accountConnected = !!entry.connected;
            accountLastError = entry.lastError;
            accountLastConnectedTime = entry.lastConnectedTime;
            accountLastMessageTime = entry.lastMessageTime;
        } else {
            accountConnected = false;
            accountLastError = 'Account socket not connected';
        }
    }

    const targetAcc = targetKey ? accountSessions[targetKey] : null;
    const effCookies = (targetAcc && targetAcc.cookies) || sessionData.cookies || '';
    const effUtk = (targetAcc && targetAcc.utk) || sessionData.utk || '';
    const hasPhp = effCookies.includes('PHPSESSID');
    const cookieKeys = effCookies ? effCookies.split(';').map(c => c.trim().split('=')[0]).filter(Boolean) : [];
    const hasAuthCookies = Boolean(
        effCookies && (
            hasPhp ||
            effCookies.includes('bc_auth') ||
            effCookies.includes('chat-session') ||
            cookieKeys.length > 0
        )
    );

    const accountsSummary = {};
    for (const [k, acc] of Object.entries(accountSessions)) {
        if (!acc.revoked) {
            const entry = accountSockets.get(k);
            accountsSummary[k] = {
                connected: entry ? !!entry.connected : false,
                lastConnectedTime: entry ? entry.lastConnectedTime : null,
                lastError: entry ? entry.lastError : null,
                lastMessageTime: entry ? entry.lastMessageTime : null
            };
        }
    }

    const relevantMessages = targetKey ? messages.filter(m => m.owner === targetKey) : messages;
    const rawDeviceId = req.query && req.query.device_id;
    const deviceId = typeof rawDeviceId === 'string' ? rawDeviceId.trim() : '';
    if (rawDeviceId !== undefined && !/^[a-zA-Z0-9._:-]{1,128}$/.test(deviceId)) {
        return res.status(400).json({ ok: false, error: 'Invalid device_id' });
    }
    const currentSeq = targetKey ? (ownerSeqCounters[targetKey] || 0) : null;
    const cursor = targetKey && deviceId ? deviceCursors[`${targetKey}:${deviceId}`] : null;
    const ackEpochMatches = Boolean(cursor && String(cursor.epoch) === String(SERVER_EPOCH));
    const deviceAckSeq = targetKey && deviceId
        ? (ackEpochMatches && Number.isSafeInteger(cursor.ack_seq) && cursor.ack_seq >= 0 && cursor.ack_seq <= currentSeq ? cursor.ack_seq : 0)
        : null;
    const pendingForDevice = deviceAckSeq === null ? null
        : relevantMessages.filter(m => Number.isSafeInteger(m.seq) && m.seq > deviceAckSeq).length;
    const legacyUnsyncedCount = relevantMessages.filter(m => !m.synced).length;

    res.json({
        ok: true,
        socketConnected: isAnySocketConnected,
        siteUrl: SITE_URL,
        hasSession: !!(effUtk || effCookies),
        sessionUtkPresent: !!effUtk,
        sessionCookiesPresent: !!effCookies,
        hasPhpsessid: hasPhp || hasAuthCookies,
        hasSessionCookies: hasAuthCookies,
        cookieKeys: cookieKeys,
        sessionLastUpdated: (targetAcc && targetAcc.lastUpdated) || sessionData.lastUpdated,
        lastConnectedTime: accountLastConnectedTime || sockStatus.lastConnectedTime,
        lastError: accountLastError || sockStatus.lastError,
        accountConnected: accountConnected !== undefined ? accountConnected : isAnySocketConnected,
        accountLastError: accountLastError || sockStatus.lastError,
        accountLastConnectedTime: accountLastConnectedTime || sockStatus.lastConnectedTime,
        accountLastMessageTime: accountLastMessageTime,
        accounts: accountsSummary,
        retentionPolicy: 'fifo',
        maxRetentionMessages: MAX_MESSAGES_PER_ACCOUNT,
        currentRetentionCount: messages.length,
        pollerActive: true,
        storageHealth: storageHealth,
        lastPollTime: sockStatus.lastPollStats.lastPollTime,
        lastPollStatus: sockStatus.lastPollStats.status,
        lastPollCycles: sockStatus.lastPollStats.totalCycles,
        totalMessages: relevantMessages.length,
        // Legacy flags are not delivery receipts. With a device, count only
        // retained rows after its durable ACK, within this account and epoch.
        unsyncedCount: pendingForDevice === null ? legacyUnsyncedCount : pendingForDevice,
        legacyUnsyncedCount,
        pendingForDevice,
        deviceAckSeq,
        current_seq: currentSeq,
        epoch: SERVER_EPOCH
    });
}));

// 2.1 Live Logs API (For inspection & forensics)
app.get('/api/logs', requireAuth, storageRoute(async (req, res) => {
    res.json({
        ok: true,
        count: serverLogs.length,
        logs: serverLogs
    });
}));

// 3-5. Message Sync, Archival, Tombstone Deletion, and Conversation Routes
registerMessageRoutes(app, {
    fs,
    requireAuth,
    storageRoute,
    getOwnerId,
    getMessages: () => messages,
    setMessages: (next) => { messages = next; },
    getOwnerSeqCounters: () => ownerSeqCounters,
    setOwnerSeqCounters: (next) => { ownerSeqCounters = next; },
    getDeviceCursors: () => deviceCursors,
    setDeviceCursors: (next) => { deviceCursors = next; },
    getDeletionCutoffs: () => deletionCutoffs,
    setDeletionCutoffs: (next) => { deletionCutoffs = next; },
    getStorageHealth: () => storageHealth,
    setStorageHealth: (next) => { storageHealth = next; },
    getServerEpoch: () => SERVER_EPOCH,
    nextOwnerSeq,
    rollbackOwnerSeq,
    isPeerTombstoned,
    applyRetentionPolicy,
    saveJsonAsync,
    recordIncomingToPendingTransaction,
    loadJson,
    files: {
        MESSAGES_FILE,
        OWNER_SEQUENCES_FILE,
        DEVICE_CURSORS_FILE,
        DELETION_CUTOFFS_FILE,
        TRANSACTION_FILE
    }
});

// 5.1-8. Session Enrollment, Revocation, Account Cleanup, and Diagnostics
registerSessionRoutes(app, {
    fs,
    requireAuth,
    checkAuth,
    storageRoute,
    getOwnerId,
    getAdminRecoveryKey,
    getSessionData: () => sessionData,
    setSessionData: (next) => { sessionData = next; },
    getAccountSessions: () => accountSessions,
    setAccountSessions: (next) => { accountSessions = next; },
    getMessages: () => messages,
    setMessages: (next) => { messages = next; },
    getOwnerSeqCounters: () => ownerSeqCounters,
    setOwnerSeqCounters: (next) => { ownerSeqCounters = next; },
    getDeletionCutoffs: () => deletionCutoffs,
    setDeletionCutoffs: (next) => { deletionCutoffs = next; },
    getStorageHealth: () => storageHealth,
    setStorageHealth: (next) => { storageHealth = next; },
    reconcileRecoveredMessagesList,
    reconcileOwnerSequenceHorizons,
    nextOwnerSeq,
    rollbackOwnerSeq,
    applyRetentionPolicy,
    saveJsonAsync,
    loadJson,
    addLog,
    socketPolling,
    setTimeoutFn: setTimeout,
    files: {
        TRANSACTION_FILE,
        DELETION_CUTOFFS_FILE,
        ACCOUNTS_FILE,
        MESSAGES_FILE,
        OWNER_SEQUENCES_FILE,
        SESSION_FILE
    }
});

// Start Server
let selfPingTimer = null;
let httpServer = null;
Promise.all(startupStorageTasks).then(() => {
if (gracefulShutdownStarted) return;
httpServer = app.listen(PORT, '0.0.0.0', () => {
    console.log(`=================================================`);
    console.log(`👻 Ghost Cloud Relay Server is RUNNING on port ${PORT}`);
    console.log(`🔒 Secret Key: configured (${GHOST_SECRET.length} chars)`);
    console.log(`🌐 Target: ${SITE_URL}${SOCKET_PATH}`);
    console.log(`=================================================`);

    // Initial socket connect & Polling Engine boot
    initChatSocket();
    startPollingEngine();

    // Render Free Tier Keep-Alive: Ping self every 90 seconds to prevent sleeping
    const SELF_URL = process.env.RENDER_EXTERNAL_URL || 'https://ghost-cloud-relay.onrender.com';
    selfPingTimer = setInterval(() => {
        fetch(`${SELF_URL}/api/health`, { signal: AbortSignal.timeout(10000) }).catch(() => {});
    }, 90 * 1000);
});
}).catch(error => scheduleFatalExit('Storage startup failed', error));

let gracefulShutdownStarted = false;
function gracefulShutdown(signal) {
    if (gracefulShutdownStarted) return;
    gracefulShutdownStarted = true;
    console.log(`[Process] ${signal} received; closing listeners and sockets.`);
    if (selfPingTimer) clearInterval(selfPingTimer);
    socketPolling.stopPollingEngine();
    let finished = false;
    let forceTimer;
    const finish = async () => {
        if (finished) return;
        finished = true;
        try {
            await Promise.all(startupStorageTasks);
            await storageTransactions.close();
            if (runtimeStorage) await runtimeStorage.close();
            if (forceTimer) clearTimeout(forceTimer);
            try { if (fs.existsSync(PID_FILE)) fs.unlinkSync(PID_FILE); } catch (_) {}
            if (typeof process.exit === 'function') process.exit(0);
        } catch (error) {
            console.error('[Storage] Shutdown drain failed:', error.message);
            if (typeof process.exit === 'function') process.exit(1);
        }
    };
    if (httpServer && typeof httpServer.close === 'function') {
        // Leave time for the active atomic commit before Render's termination
        // deadline. Never report a clean shutdown if the drain did not finish.
        forceTimer = setTimeout(() => { if (typeof process.exit === 'function') process.exit(1); }, 25000);
        if (forceTimer && typeof forceTimer.unref === 'function') forceTimer.unref();
        httpServer.close(finish);
    } else {
        finish();
    }
}
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));
