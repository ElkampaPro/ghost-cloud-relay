'use strict';

const assert = require('node:assert/strict');
const { createSocketPollingEngine } = require('../socket-polling');
const { registerMessageRoutes } = require('../message-routes');
const { restorePendingTransaction } = require('../transaction-recovery');

function testExpiredSocket() {
    const intervals = [];
    const sockets = [];
    let reconnects = 0;
    let session = { cookies: 'user_id=100; PHPSESSID=fixture', utk: 'old-token' };
    const accounts = { '100': session };
    const engine = createSocketPollingEngine({
        io() {
            const handlers = {};
            const socket = {
                connected: false,
                on(event, handler) { handlers[event] = handler; },
                onAny() {}, removeAllListeners() {}, disconnect() {},
                connect() { reconnects++; }
            };
            sockets.push({ socket, handlers });
            return socket;
        },
        getAccountSessions: () => accounts,
        getSessionData: () => session,
        addLog() {}, storageEvent: handler => handler,
        timers: {
            setTimeout: () => 1, clearTimeout() {}, clearInterval() {},
            setInterval(handler) { intervals.push(handler); return intervals.length; }
        }
    });
    engine.initChatSocket();
    for (let i = 0; i < 2; i++) sockets[0].handlers.connect_error({ message: 'unauthorized' });
    assert.equal(engine.accountSockets.get('100').authExpired, true);
    engine.startPollingEngine();
    for (let i = 0; i < 3; i++) intervals[1]();
    assert.equal(reconnects, 0, 'Watchdog must not reconnect expired credentials via fallback');
    engine.connectAccountSocket('100', session.cookies, session.utk);
    engine.initChatSocket();
    assert.equal(reconnects, 0, 'Other callers must also respect expired credentials');
    session = accounts['100'] = { ...session, utk: 'renewed-token' };
    engine.initChatSocket();
    assert.equal(sockets.length, 2, 'Updated credentials create a fresh socket');
    assert.equal(engine.accountSockets.get('100').authExpired, undefined);
    // Also exercise the fallback when no account registry entry is present.
    sockets[1].handlers.connect_error({ message: 'unauthorized' });
    sockets[1].handlers.connect_error({ message: 'unauthorized' });
    delete accounts['100'];
    intervals[1]();
    assert.equal(reconnects, 0, 'Legacy fallback must respect the expired socket too');
    engine.stopPollingEngine();
}

async function testDeleteRollback(failRollback) {
    const routes = new Map();
    const files = { TRANSACTION_FILE: 'journal', DELETION_CUTOFFS_FILE: 'cutoffs', MESSAGES_FILE: 'messages' };
    let messages = [{ id: 'a', owner: '100', peerId: '42', timestamp: 100 }];
    let cutoffs = { '100:42': 1 };
    let health = { ok: true };
    const disk = { cutoffs: structuredClone(cutoffs), messages: structuredClone(messages) };
    const fs = {
        existsSync: file => Object.hasOwn(disk, file),
        unlinkSync(file) { delete disk[file]; }
    };
    const loadJson = (file, fallback) => Object.hasOwn(disk, file) ? structuredClone(disk[file]) : fallback;
    registerMessageRoutes({ post(p, ...handlers) { routes.set(p, handlers); }, get() {} }, {
        fs, files, requireAuth() {}, storageRoute: handler => handler,
        getOwnerId: async () => '100',
        getMessages: () => messages, setMessages: value => { messages = value; },
        getDeletionCutoffs: () => cutoffs, setDeletionCutoffs: value => { cutoffs = value; },
        getStorageHealth: () => health, setStorageHealth: value => { health = value; }, loadJson,
        async saveJsonAsync(file, value) {
            if (file === 'messages' || (failRollback && file === 'cutoffs' && value['100:42'] === 1)) return false;
            disk[file] = structuredClone(value);
            return true;
        }
    });
    let status = 200;
    const call = () => routes.get('/api/messages/delete-peer').at(-1)(
        { body: { peerId: '42', beforeTimestamp: 200 }, headers: {} },
        { status(value) { status = value; return this; }, json() {} }
    );
    await call();
    assert.equal(status, 500);
    assert.deepEqual(cutoffs, disk.cutoffs, 'Memory must match the durable tombstone');
    assert.equal(Object.hasOwn(disk, 'journal'), failRollback, 'Failed rollback must retain the recovery journal');
    assert.equal(health.ok, !failRollback);
    assert.deepEqual(messages, disk.messages);
    if (failRollback) {
        assert.equal(disk.journal.status, 'pending');
        assert.equal(disk.journal.previous.deletionCutoffs['100:42'], 1);
        await call();
        assert.equal(status, 503, 'Pending recovery blocks another deletion');
        const recovered = await restorePendingTransaction({
            fs, files, transactionFile: 'journal', loadJson,
            async writeFileFn(file, value) { disk[file] = structuredClone(value); return true; },
            reconcileRecoveredMessagesList: previous => previous,
            getMessages: () => messages,
            applyRecoveredState(state) { cutoffs = state.deletionCutoffs; messages = state.messages; }
        });
        assert.equal(recovered.ok, true);
        assert.equal(Object.hasOwn(disk, 'journal'), false);
        assert.equal(cutoffs['100:42'], 1);
        assert.deepEqual(cutoffs, disk.cutoffs);
        assert.deepEqual(messages, disk.messages);
    }
}

(async () => {
    testExpiredSocket();
    await testDeleteRollback(false);
    await testDeleteRollback(true);
    console.log('PASS expired-session pause/renewal and durable failed-delete rollback/recovery; no network.');
})().catch(error => { console.error(error); process.exitCode = 1; });
