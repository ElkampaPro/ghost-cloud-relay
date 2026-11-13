'use strict';
const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const source = fs.readFileSync(require.resolve('../server.js'), 'utf8');
function section(start, end) {
    const first = source.indexOf(start), last = source.indexOf(end, first);
    assert.ok(first >= 0 && last > first, 'Server section exists');
    return source.slice(first, last);
}

function expiredCredentials() {
    const intervals = [], sockets = [];
    let reconnects = 0;
    const session = { cookies: 'user_id=100; PHPSESSID=fixture', utk: 'fixture-token' };
    const c = {
        console: { log() {} }, SITE_URL: 'https://fixture.invalid', SOCKET_PATH: '/io/',
        accountSockets: new Map(), accountSessions: { '100': session }, sessionData: session,
        SOCKET_CONNECT_TIMEOUT: 20000, socketConnectingStartedAt: null,
        socketConnected: false, chatSocket: null, lastConnectedTime: null, lastError: null,
        pollIntervalTimer: null, pollStartTimer: null, pollWatchdogTimer: null,
        addLog() {}, storageEvent: fn => fn, pollArabicChatOnce() {},
        areCookiesEquivalent: (a, b) => a === b,
        extractStableAccountId: () => '100', storedSessionIdentity: () => '100',
        setTimeout: () => 1, clearTimeout() {}, clearInterval() {},
        setInterval(fn) { intervals.push(fn); return intervals.length; },
        io() {
            const handlers = {};
            const socket = {
                connected: false, on(event, fn) { handlers[event] = fn; },
                onAny() {}, removeAllListeners() {}, disconnect() {},
                connect() { reconnects++; }
            };
            sockets.push({ socket, handlers }); return socket;
        }
    };
    vm.createContext(c);
    vm.runInContext(section('function disconnectAccountSocket(', 'async function persistPrivateDeletion('), c);
    vm.runInContext(section('function startPollingEngine()', '// CORS configuration'), c);
    c.connectAccountSocket('100', session.cookies, session.utk);
    for (let i = 0; i < 2; i++) sockets[0].handlers.connect_error({ message: 'unauthorized' });
    assert.equal(c.accountSockets.get('100').authExpired, true);
    c.startPollingEngine();
    for (let i = 0; i < 3; i++) intervals[1]();
    assert.equal(reconnects, 0, 'Watchdog must pause expired credentials, including fallback');
    c.connectAccountSocket('100', session.cookies, session.utk);
    assert.equal(reconnects, 0, 'Direct reconnect must respect authentication pause');
    c.sessionData = c.accountSessions['100'] = { ...session, utk: 'renewed-token' };
    c.connectAccountSocket('100', session.cookies, 'renewed-token');
    assert.equal(sockets.length, 2, 'New credentials create a fresh socket');
    assert.equal(c.accountSockets.get('100').authExpired, undefined);
    for (let i = 0; i < 2; i++) sockets[1].handlers.connect_error({ message: 'unauthorized' });
    delete c.accountSessions['100'];
    intervals[1]();
    assert.equal(reconnects, 0, 'Legacy fallback also pauses expired credentials');
}

async function failedDeletion(failRollback) {
    const routes = new Map();
    const disk = { cutoffs: { '100:42': 1 }, messages: [{ id: 'a', owner: '100', peerId: '42', timestamp: 100 }] };
    const c = {
        console: { log() {}, error() {} },
        messages: structuredClone(disk.messages), deletionCutoffs: structuredClone(disk.cutoffs), storageHealth: { ok: true },
        TRANSACTION_FILE: 'journal', MESSAGES_FILE: 'messages', DELETION_CUTOFFS_FILE: 'cutoffs',
        app: { post(p, ...handlers) { routes.set(p, handlers); } },
        requireAuth() {}, storageRoute: fn => fn, getOwnerId: async () => '100',
        fs: { existsSync: file => Object.hasOwn(disk, file), unlinkSync(file) { delete disk[file]; } },
        loadJson: (file, fallback) => Object.hasOwn(disk, file) ? structuredClone(disk[file]) : fallback,
        async saveJsonAsync(file, value) {
            if (file === 'messages' || (failRollback && file === 'cutoffs' && value['100:42'] === 1)) return false;
            disk[file] = JSON.parse(JSON.stringify(value)); return true;
        }
    };
    vm.createContext(c);
    vm.runInContext(section("app.post('/api/messages/delete-peer'", '// 5. Get Full Conversations'), c);
    let status = 200;
    const call = () => routes.get('/api/messages/delete-peer').at(-1)(
        { body: { peerId: '42', beforeTimestamp: 200 } },
        { status(n) { status = n; return this; }, json() {} }
    );
    await call();
    assert.equal(status, 500);
    assert.equal(c.deletionCutoffs['100:42'], disk.cutoffs['100:42'], 'Memory matches durable tombstone');
    assert.equal(Object.hasOwn(disk, 'journal'), failRollback, 'Failed rollback preserves recovery journal');
    assert.equal(c.storageHealth.ok, !failRollback);
    assert.equal(disk.messages.length, 1, 'Original message remains stored');
    if (failRollback) {
        assert.equal(disk.journal.status, 'pending');
        assert.equal(disk.journal.previous.deletionCutoffs['100:42'], 1);
        await call();
        assert.equal(status, 503, 'Further deletion waits for recovery');
    }
}
(async () => {
    expiredCredentials();
    await failedDeletion(false);
    await failedDeletion(true);
    console.log('PASS expired credential pause/renewal; failed deletion rollback preserves recovery journal; no network.');
})().catch(error => { console.error(error); process.exitCode = 1; });
