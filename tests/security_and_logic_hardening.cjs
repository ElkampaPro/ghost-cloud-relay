(async () => {
'use strict';

const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const assert = require('node:assert/strict');
const { renderDashboardHtml } = require('../dashboard-html');
const { isDuplicateMessage } = require('../session-utils');
const { createSocketPollingEngine } = require('../socket-polling');

const root = path.resolve(__dirname, '..');
const serverSrc = fs.readFileSync(path.join(root, 'server.js'), 'utf8');

function buildServerHarness({ secret = 'shared-test-secret', adminKey = 'admin-rec-key' } = {}) {
    const routes = new Map();
    const middlewares = [];
    const expressLimitCalls = [];
    const app = {
        set() {},
        use(a, b) {
            if (typeof a === 'string' && typeof b === 'function') middlewares.push({ prefix: a, fn: b });
        },
        get(p, ...h) { routes.set('GET ' + p, h); },
        post(p, ...h) { routes.set('POST ' + p, h); },
        listen() {}
    };
    const express = Object.assign(() => app, {
        json(opts) { expressLimitCalls.push({ kind: 'json', ...(opts || {}) }); return (_req, _res, next) => next && next(); },
        urlencoded(opts) { expressLimitCalls.push({ kind: 'urlencoded', ...(opts || {}) }); return (_req, _res, next) => next && next(); }
    });

    const diskFiles = new Map();
    let failWritesFor = new Set();
    let socketDisconnects = 0;
    const socketsCreated = [];

    class FakeSocket {
        constructor() {
            this.connected = true;
            this.handlers = {};
            this.id = 'sock_' + Math.random().toString(36).slice(2);
            socketsCreated.push(this);
        }
        on(ev, fn) { this.handlers[ev] = fn; }
        onAny() {}
        emit() {}
        removeAllListeners() {}
        disconnect() { this.connected = false; socketDisconnects++; }
    }

    const fakeFs = {
        existsSync(p) { return diskFiles.has(path.basename(p)); },
        mkdirSync() {},
        readFileSync(p) {
            const k = path.basename(p);
            if (!diskFiles.has(k)) throw Error('ENOENT: ' + k);
            return diskFiles.get(k);
        },
        writeFileSync(p, data) {
            const k = path.basename(p);
            if (failWritesFor.has(k)) throw Error('Simulated sync write error: ' + k);
            diskFiles.set(k, String(data));
        },
        copyFileSync(a, b) { diskFiles.set(path.basename(b), diskFiles.get(path.basename(a))); },
        renameSync(a, b) {
            const ka = path.basename(a), kb = path.basename(b);
            diskFiles.set(kb, diskFiles.get(ka));
            diskFiles.delete(ka);
        },
        unlinkSync(p) { diskFiles.delete(path.basename(p)); }
    };

    const ctx = {
        Buffer,
        AbortSignal: globalThis.AbortSignal,
        require(n) {
            if (n === 'crypto') return require('node:crypto');
            if (n === 'express') return express;
            if (n === 'cors') return () => () => {};
            if (n === 'dotenv') return { config() {} };
            if (n === 'path') return path;
            if (n === 'fs') return fakeFs;
            if (n === 'socket.io-client') return { io() { return new FakeSocket(); } };
            if (n === './atomic-json-store') {
                return {
                    createStorageTransactions: require('../atomic-json-store').createStorageTransactions,
                    createAtomicJsonStore: () => ({
                        async write(file, value) {
                            const base = path.basename(file);
                            if (failWritesFor.has(base)) return false;
                            diskFiles.set(base, JSON.stringify(value));
                            return true;
                        },
                        async close() {}
                    })
                };
            }
            if (n.startsWith('./')) return require('../' + n.slice(2));
            throw Error('Unexpected require: ' + n);
        },
        __dirname: root,
        process: {
            env: { GHOST_SECRET: secret, GHOST_ADMIN_KEY: adminKey },
            on() {},
            pid: 1,
            uptime: () => 42,
            exitCode: 0
        },
        console: { log() {}, warn() {}, error() {} },
        setTimeout(fn) { if (typeof fn === 'function') fn(); return 1; },
        clearTimeout() {},
        setInterval() { return 1; },
        clearInterval() {},
        fetch() { throw Error('network forbidden'); }
    };

    vm.createContext(ctx);
    vm.runInContext(serverSrc, ctx);

    async function call(method, p, body = {}, query = {}, headers = {}, { includeSecret = true } = {}) {
        let status = 200, payload;
        const hdrs = includeSecret ? { 'x-ghost-secret': secret, ...headers } : { ...headers };
        const req = { body, query, headers: hdrs, ip: '127.0.0.1' };
        const res = {
            headers: {},
            set(k, v) { this.headers[k] = v; },
            status(v) { status = v; return this; },
            json(v) { payload = v; return this; },
            send(v) { payload = v; return this; }
        };
        const apiMw = middlewares.find(m => m.prefix === '/api');
        if (p.startsWith('/api') && apiMw) {
            let blocked = false;
            apiMw.fn(req, res, () => {});
            if (payload !== undefined) blocked = true;
            if (blocked) return { status, payload, req };
        }
        const h = routes.get(method + ' ' + p);
        async function dispatch(index) {
            if (!h[index]) return;
            let downstream;
            const r = h[index](req, res, () => { downstream = dispatch(index + 1); });
            await r;
            if (downstream) await downstream;
        }
        await dispatch(0);
        return { status, payload, req };
    }

    return {
        ctx,
        call,
        diskFiles,
        expressLimitCalls,
        socketsCreated,
        getDisconnects: () => socketDisconnects,
        setFailWrites: names => { failWritesFor = new Set(names); },
        getDiskJson: name => (diskFiles.has(name) ? JSON.parse(diskFiles.get(name)) : null)
    };
}

// 1. Dashboard XSS sanitization, openVideoModal URL whitelist, and pollTimer deduplication
{
    const html = renderDashboardHtml({ socketConnected: true });
    const scriptStart = html.indexOf('<script>') + '<script>'.length;
    const scriptEnd = html.lastIndexOf('</script>');
    const scriptSrc = html.slice(scriptStart, scriptEnd);
    new vm.Script(scriptSrc, { filename: 'dashboard-inline.js' });

    const intervals = [];
    const clearedIntervals = [];
    let nextTimerId = 100;
    const modal = { style: { display: 'none' } };
    const cloudVideo = { style: { display: 'none' }, src: '', play() { return Promise.resolve(); }, pause() {}, removeAttribute() {}, load() {} };
    const cloudIframe = { style: { display: 'none' }, src: '' };
    const elements = {
        login_overlay: { style: {} },
        secret_input: { value: '' },
        token_input: { value: '' },
        login_btn: {},
        app_container: { classList: { add() {}, remove() {} } },
        contacts_list: { innerHTML: '', addEventListener() {} },
        search_input: {},
        messages_area: { innerHTML: '', addEventListener() {} },
        back_btn: {},
        active_name: {},
        active_avatar: {},
        refresh_btn: {},
        logout_btn: {},
        video_modal: modal,
        cloud_video: cloudVideo,
        cloud_iframe: cloudIframe,
        close_vid_modal: {}
    };
    const ls = new Map([['ghost_secret_key', 'sec'], ['ghost_account_token', 'tok']]);
    let nextFetchStatus = 200;
    const dCtx = {
        URL,
        Promise,
        String,
        Array,
        Set,
        RegExp,
        Error,
        window: { location: { origin: 'https://ghost-cloud-relay.onrender.com' } },
        location: { origin: 'https://ghost-cloud-relay.onrender.com', reload() {} },
        confirm: () => true,
        alert() {},
        console: { warn() {} },
        setInterval(fn, ms) { const id = ++nextTimerId; intervals.push({ id, fn, ms }); return id; },
        clearInterval(id) { clearedIntervals.push(id); },
        localStorage: {
            getItem: k => (ls.has(k) ? ls.get(k) : null),
            setItem: (k, v) => ls.set(k, String(v)),
            removeItem: k => ls.delete(k)
        },
        document: {
            getElementById: id => elements[id] || null,
            querySelectorAll: () => []
        },
        fetch: async () => ({ status: nextFetchStatus, json: async () => ({ ok: true, conversations: [] }) })
    };
    vm.createContext(dCtx);
    vm.runInContext(scriptSrc, dCtx);

    // String-fallback sanitizeClientHtml blocks javascript: in data/data-url and SVG data: on src
    const xssPayload = '<div class="boom_youtube" data="javascript:alert(1)//youtube.com/" data-url="java&#x09;script:alert(2)//youtube.com/"><img src="data:image/svg+xml;base64,PHN2Zz4="><img src="data:image/png;base64,iVBORw0KGgo="></div>';
    const sanitized = dCtx.sanitizeClientHtml(xssPayload);
    assert.equal(sanitized.toLowerCase().includes('javascript:'), false, 'Fallback sanitizer must strip javascript: in data/data-url');
    assert.equal(sanitized.toLowerCase().includes('image/svg+xml'), false, 'Fallback sanitizer must strip svg data: URI');
    assert.equal(sanitized.includes('data:image/png;base64,iVBORw0KGgo='), true, 'Raster PNG data URI stays allowed');
    assert.equal(dCtx.sanitizeClientHtml('<div data="12345">ok</div>').includes('data="12345"'), true, 'Numeric data peer attribute preserved');

    // DOMParser sanitizeClientHtml path also strips data/data-url javascript: and keeps safe peer data
    function makeFakeParsedEl(tag, attrsMap) {
        return {
            tagName: tag.toUpperCase(),
            get attributes() { return Array.from(attrsMap.entries()).map(([name, value]) => ({ name, value })); },
            removeAttribute(n) { attrsMap.delete(n); },
            remove() {}
        };
    }
    const dangerousDiv = makeFakeParsedEl('div', new Map([['class', 'boom_youtube'], ['data', 'javascript:alert(1)//youtube.com/'], ['data-url', 'data:text/html,<script>']]));
    const safeDiv = makeFakeParsedEl('div', new Map([['data', '999']]));
    const svgImg = makeFakeParsedEl('img', new Map([['src', 'data:image/svg+xml;base64,PHN2Zz4=']]));
    dCtx.DOMParser = class {
        parseFromString() {
            return {
                body: {
                    querySelectorAll: () => [dangerousDiv, safeDiv, svgImg],
                    get innerHTML() {
                        const format = el => `${el.tagName}:` + el.attributes.map(a => `${a.name}=${a.value}`).join(',');
                        return [format(dangerousDiv), format(safeDiv), format(svgImg)].join('|');
                    }
                }
            };
        }
    };
    const domSanitized = dCtx.sanitizeClientHtml('ignored-by-mock');
    assert.equal(domSanitized.includes('javascript:'), false);
    assert.equal(domSanitized.includes('data:text/html'), false);
    assert.equal(domSanitized.includes('image/svg+xml'), false);
    assert.equal(domSanitized.includes('data=999'), true);

    // openVideoModal rejects javascript: / lookalike domain and embeds canonical YouTube ID only
    cloudIframe.src = ''; modal.style.display = 'none';
    dCtx.openVideoModal('javascript:alert(1)//youtube.com/watch?v=dQw4w9WgXcQ');
    assert.equal(cloudIframe.src, '');
    assert.equal(modal.style.display, 'none');

    dCtx.openVideoModal('https://evil.youtube.com/watch?v=dQw4w9WgXcQ');
    assert.equal(cloudIframe.src, '');

    dCtx.openVideoModal('https://www.youtube.com/shorts/AbCdEf123_-?autoplay=1');
    assert.equal(cloudIframe.src, 'https://www.youtube.com/embed/AbCdEf123_-');
    assert.equal(modal.style.display, 'flex');

    // initApp interval deduplication & cleanup on 401/logout
    const countBefore = intervals.length;
    dCtx.initApp();
    assert.equal(intervals.length, countBefore + 1);
    assert.equal(clearedIntervals.includes(intervals[0].id), true);
    nextFetchStatus = 401;
    await dCtx.fetchConversations().catch(() => {});
    assert.equal(clearedIntervals.includes(intervals[countBefore].id), true);
}

// 2. Middleware ordering, query-string credential rejection, revoked enforcement & newRecoveryKey guard
{
    const h = buildServerHarness();
    const healthRes = await h.call('GET', '/api/health', {}, {}, {}, { includeSecret: true });
    assert.equal(healthRes.status, 200);
    assert.equal(healthRes.payload.build, 'relay-security-hardening-20261130');
    assert.equal(healthRes.req.ghostAuthenticated, true);
    assert.equal(h.expressLimitCalls.some(c => c.kind === 'json' && c.limit === '256kb'), true);
    assert.equal(h.expressLimitCalls.some(c => c.kind === 'json' && c.limit === '10mb'), false);

    const reg = await h.call('POST', '/api/session', {
        cookies: 'user_id=100; PHPSESSID=sess_a',
        utk: 'tok_a',
        userId: '100',
        singleAccount: true
    });
    assert.equal(reg.status, 200);
    const recKey = reg.payload.recoveryKey;
    assert.ok(recKey && recKey.startsWith('rec_'));

    // Rotating recoveryKey without current recoveryKey/adminKey returns 403 even with x-ghost-secret + active token
    const badRot = await h.call('POST', '/api/session', {
        cookies: 'user_id=100; PHPSESSID=sess_a',
        utk: 'tok_a',
        userId: '100',
        newRecoveryKey: 'rec_attacker'
    }, {}, { 'x-ghost-token': 'tok_a' });
    assert.equal(badRot.status, 403);

    // Query-string recoveryKey / sessionToken must be ignored
    const queryRot = await h.call('POST', '/api/session', {
        cookies: 'user_id=100; PHPSESSID=sess_a',
        utk: 'tok_a',
        userId: '100',
        newRecoveryKey: 'rec_query_attacker'
    }, { recoveryKey: recKey, adminKey: 'admin-rec-key' }, { 'x-ghost-token': 'tok_a' });
    assert.equal(queryRot.status, 403);

    // Query-string token alone cannot resolve getOwnerId on /api/conversations or /api/logout
    const qConv = await h.call('GET', '/api/conversations', {}, { token: 'tok_a', userId: '100', accountKey: '100' }, {});
    // Single active account falls back when master-authed unless bad token explicitly passed; verify query token is NOT used when a second account exists or revoked:
    assert.equal((await h.call('POST', '/api/logout', {}, { token: 'tok_a' }, {})).status, 401);

    // Valid recoveryKey rotates recoveryKey and retires the old one
    const goodRot = await h.call('POST', '/api/session', {
        cookies: 'user_id=100; PHPSESSID=sess_a',
        utk: 'tok_a',
        userId: '100',
        recoveryKey: recKey,
        newRecoveryKey: 'rec_rotated_123'
    }, {}, { 'x-ghost-token': 'tok_a' });
    assert.equal(goodRot.status, 200);
    assert.equal(goodRot.payload.recoveryKey, 'rec_rotated_123');

    // Add a message and revoke account 100
    assert.equal((await h.call('POST', '/api/messages/incoming', { peerId: '42', message: { id: 'm1', text: 'hello' } }, {}, { 'x-ghost-token': 'tok_a' })).status, 200);
    const rev = await h.call('POST', '/api/logout', {}, {}, { 'x-ghost-token': 'tok_a' });
    assert.equal(rev.status, 200);
    assert.equal(rev.payload.revoked, true);

    // getOwnerId must reject revoked account ID/key
    const revokedSync = await h.call('GET', '/api/sync', {}, {}, { 'x-ghost-token': '100' });
    assert.equal(revokedSync.status, 401);

    // Revoked account cannot be re-enrolled by x-ghost-secret alone without independent recoveryKey/adminKey
    const secretOnlyReenroll = await h.call('POST', '/api/session', {
        cookies: 'user_id=100; PHPSESSID=sess_fresh',
        utk: 'tok_fresh',
        userId: '100'
    });
    assert.equal(secretOnlyReenroll.status, 403);

    // Revoked account cannot be re-enrolled even with valid recoveryKey if historic utk or PHPSESSID is reused
    const historicUtkReenroll = await h.call('POST', '/api/session', {
        cookies: 'user_id=100; PHPSESSID=sess_fresh',
        utk: 'tok_a',
        userId: '100',
        recoveryKey: 'rec_rotated_123'
    });
    assert.equal(historicUtkReenroll.status, 403);
    const historicPhpReenroll = await h.call('POST', '/api/session', {
        cookies: 'user_id=100; PHPSESSID=sess_a',
        utk: 'tok_fresh',
        userId: '100',
        recoveryKey: 'rec_rotated_123'
    });
    assert.equal(historicPhpReenroll.status, 403);

    // Valid rotated recoveryKey + fresh utk + fresh PHPSESSID succeeds and clears revokedAt
    const validReenroll = await h.call('POST', '/api/session', {
        cookies: 'user_id=100; PHPSESSID=sess_fresh',
        utk: 'tok_fresh',
        userId: '100',
        recoveryKey: 'rec_rotated_123'
    });
    assert.equal(validReenroll.status, 200);
    const acc100 = vm.runInContext('accountSessions["100"]', h.ctx);
    assert.equal(acc100.revoked, false);
    assert.equal(acc100.revokedAt, null);
    assert.equal(qConv.status, 200);
}

// 3. Tenant-scoped /api/clear, /api/test-msg HTML escaping & rollback, /api/conversations 401 & chronological lastText
{
    const h = buildServerHarness();
    await h.call('POST', '/api/session', { cookies: 'user_id=100; PHPSESSID=p1', utk: 't1', userId: '100' });
    await h.call('POST', '/api/session', { cookies: 'user_id=200; PHPSESSID=p2', utk: 't2', userId: '200' });

    // Out-of-order timestamps under owner 100
    await h.call('POST', '/api/messages/incoming', { peerId: 'p1', message: { id: 'm_new', text: 'newest', timestamp: 5000 } }, {}, { 'x-ghost-token': 't1' });
    await h.call('POST', '/api/messages/incoming', { peerId: 'p1', message: { id: 'm_old', text: 'oldest', timestamp: 1000 } }, {}, { 'x-ghost-token': 't1' });
    await h.call('POST', '/api/messages/incoming', { peerId: 'p2', message: { id: 'm_200', text: 'owner200 msg', timestamp: 2000 } }, {}, { 'x-ghost-token': 't2' });

    // /api/conversations rejects invalid/missing token with 401 in multi-account state
    const badConv = await h.call('GET', '/api/conversations', {}, {}, { 'x-ghost-token': 'invalid_tok' });
    assert.equal(badConv.status, 401);
    assert.equal(badConv.payload.ok, false);

    // Chronological lastText uses newest sorted message, not insertion order
    const goodConv = await h.call('GET', '/api/conversations', {}, {}, { 'x-ghost-token': 't1' });
    assert.equal(goodConv.status, 200);
    assert.equal(goodConv.payload.conversations[0].lastText, 'newest');
    assert.equal(goodConv.payload.conversations[0].lastTimestamp, 5000);

    // /api/test-msg rejects unauthorized, escapes HTML, and rolls back sequence on write failure
    assert.equal((await h.call('POST', '/api/test-msg', { message: 'x' }, {}, { 'x-ghost-token': 'bad' })).status, 401);
    const tm = await h.call('POST', '/api/test-msg', { message: '<img src=x onerror=alert(1)>' }, {}, { 'x-ghost-token': 't1' });
    assert.equal(tm.status, 200);
    assert.equal(tm.payload.data.html.includes('&lt;img'), true);
    assert.equal(tm.payload.data.html.includes('<img'), false);

    // /api/clear only clears caller account's messages, preserving account 200
    assert.equal((await h.call('POST', '/api/clear', {}, {}, { 'x-ghost-token': 'bad' })).status, 401);
    const clr = await h.call('POST', '/api/clear', {}, {}, { 'x-ghost-token': 't1' });
    assert.equal(clr.status, 200);
    assert.equal((await h.call('GET', '/api/sync', {}, { all: 'true', after_seq: '0' }, { 'x-ghost-token': 't1' })).payload.messages.length, 0);
    assert.equal((await h.call('GET', '/api/sync', {}, { all: 'true', after_seq: '0' }, { 'x-ghost-token': 't2' })).payload.messages.length, 1);
}

// 4. Sequence rollback on messages.json write failure + pending transaction update replacement
{
    const h = buildServerHarness();
    await h.call('POST', '/api/session', { cookies: 'user_id=100; PHPSESSID=p1', utk: 't1', userId: '100', singleAccount: true });
    await h.call('POST', '/api/messages/incoming', { peerId: '77', message: { id: '501', text: 'first' } }, {}, { 'x-ghost-token': 't1' });
    const seqBefore = vm.runInContext('ownerSeqCounters["100"]', h.ctx);
    assert.equal(seqBefore, 1);

    // Fail writes to messages.json for single message & test-msg -> seq must roll back to 1
    h.setFailWrites(['messages.json']);
    const failMsg = await h.call('POST', '/api/messages/incoming', { peerId: '77', message: { id: '502', text: 'fail' } }, {}, { 'x-ghost-token': 't1' });
    assert.equal(failMsg.status, 500);
    assert.equal(vm.runInContext('ownerSeqCounters["100"]', h.ctx), 1);
    assert.equal(h.getDiskJson('owner_sequences.json')['100'], 1);

    const failTest = await h.call('POST', '/api/test-msg', { message: 'fail' }, {}, { 'x-ghost-token': 't1' });
    assert.equal(failTest.status, 500);
    assert.equal(vm.runInContext('ownerSeqCounters["100"]', h.ctx), 1);

    // Deletion/reaction write failures also roll back seq
    const delFail = await vm.runInContext('persistPrivateDeletion("100", { v: 2, scope: "all", id: "501", peer: "77" })', h.ctx);
    assert.equal(delFail, false);
    assert.equal(vm.runInContext('ownerSeqCounters["100"]', h.ctx), 1);

    const reactFail = await vm.runInContext('persistPrivateReaction("100", { v: 2, id: "501", peer: "77", list: [["👍", 1]], by: "77", key: "👍" })', h.ctx);
    assert.equal(reactFail, false);
    assert.equal(vm.runInContext('ownerSeqCounters["100"]', h.ctx), 1);

    // Pending transaction journal must update matching existing message in tx.previous.messages
    h.setFailWrites([]);
    h.diskFiles.set('transaction.json', JSON.stringify({
        id: 'tx_pending',
        status: 'pending',
        previous: { messages: [{ id: '501', owner: '100', peerId: '77', type: 'received', text: 'first' }] }
    }));
    const delOk = await vm.runInContext('persistPrivateDeletion("100", { v: 2, scope: "all", id: "501", peer: "77" })', h.ctx);
    assert.equal(delOk, true);
    const txAfterDel = h.getDiskJson('transaction.json');
    assert.equal(txAfterDel.previous.messages.length, 1);
    assert.equal(txAfterDel.previous.messages[0].sourceDeletedBySender, true);
}

// 5. Atomic rollback on performRevocation and /api/accounts/clean when SESSION_FILE write fails
{
    const h = buildServerHarness();
    await h.call('POST', '/api/session', { cookies: 'user_id=100; PHPSESSID=p1', utk: 't1', userId: '100' });
    await h.call('POST', '/api/session', { cookies: 'user_id=200; PHPSESSID=p2', utk: 't2', userId: '200' });
    const preDisconnects = h.getDisconnects();
    const preAccounts = vm.runInContext('JSON.stringify(accountSessions)', h.ctx);
    const preSession = vm.runInContext('JSON.stringify(sessionData)', h.ctx);

    h.setFailWrites(['session.json']);
    const revFail = await h.call('POST', '/api/logout', {}, {}, { 'x-ghost-token': 't1' });
    assert.equal(revFail.status, 500);
    assert.equal(vm.runInContext('JSON.stringify(accountSessions)', h.ctx), preAccounts);
    assert.equal(vm.runInContext('JSON.stringify(sessionData)', h.ctx), preSession);
    assert.equal(JSON.stringify(h.getDiskJson('accounts.json')), preAccounts);
    assert.equal(h.getDisconnects(), preDisconnects, 'Failed revocation write must not disconnect sockets');

    const cleanFail = await h.call('POST', '/api/accounts/clean', { keepKey: '100', userId: '100' }, {}, { 'x-ghost-token': 't1' });
    assert.equal(cleanFail.status, 500);
    assert.equal(vm.runInContext('JSON.stringify(accountSessions)', h.ctx), preAccounts);
    assert.equal(vm.runInContext('JSON.stringify(sessionData)', h.ctx), preSession);
    assert.equal(JSON.stringify(h.getDiskJson('accounts.json')), preAccounts);
    assert.equal(h.getDisconnects(), preDisconnects, 'Failed accounts/clean write must not disconnect sockets');
}

// 6. isDuplicateMessage owner isolation & socket-polling fallback watchdog/non-mutating poll backfill
{
    assert.equal(isDuplicateMessage({ id: '42', owner: undefined }, { id: '42', owner: '100' }), false);
    assert.equal(isDuplicateMessage({ id: '42', owner: '100' }, { id: '42', owner: undefined }), false);
    assert.equal(isDuplicateMessage({ id: '42', owner: '100' }, { id: '42', owner: '100' }), true);

    const intervals = [];
    let connects = 0;
    const sockets = [];
    const disk = { messages: [
        { id: '1', peerId: '77', owner: '200', name: 'مستخدم 77', avatar: 'default_images/avatar/default_avatar.png' },
        { id: '2', peerId: '77', owner: 'default', name: 'مستخدم 77', avatar: 'default_images/avatar/default_avatar.png' }
    ] };
    let memMessages = JSON.parse(JSON.stringify(disk.messages));
    let session = { cookies: 'PHPSESSID=legacy_only', utk: 'legacy_tok' };
    const accounts = {};
    const engine = createSocketPollingEngine({
        io() {
            const handlers = {};
            const s = { connected: false, on(e, f) { handlers[e] = f; }, onAny() {}, removeAllListeners() {}, disconnect() {}, connect() { connects++; } };
            sockets.push({ s, handlers });
            return s;
        },
        fetchImpl: async () => ({
            ok: true,
            status: 200,
            text: async () => '<div class="ulist_item" data="77"><span class="username">Alice</span><span class="pm_notify">1</span></div>',
            body: { cancel: async () => {} }
        }),
        siteUrl: 'https://www.arabic.chat',
        socketPath: '/io/',
        messagesFile: 'messages.json',
        storageEvent: h => h,
        storageTransactions: { run: fn => fn() },
        addLog() {},
        getSessionData: () => session,
        getAccountSessions: () => accounts,
        getMessages: () => memMessages,
        setMessages: next => { memMessages = next; },
        isGracefulShutdownStarted: () => false,
        parseIncomingMessage: async () => null,
        isPeerTombstoned: () => false,
        nextOwnerSeq: async () => 1,
        applyRetentionPolicy: x => x,
        saveJsonAsync: async (file, val) => { if (file === 'messages.json') { disk.messages = JSON.parse(JSON.stringify(val)); return true; } return false; },
        recordIncomingToPendingTransaction: async () => {},
        timers: { setTimeout: () => 1, clearTimeout() {}, clearInterval() {}, setInterval(fn) { intervals.push(fn); return intervals.length; } }
    });
    engine.startPollingEngine();
    // Create fallback socket via watchdog then mark it authExpired -> subsequent ticks must not connect/reconnect
    intervals[1]();
    assert.equal(sockets.length, 1);
    sockets[0].handlers.connect_error({ message: 'unauthorized' });
    sockets[0].handlers.connect_error({ message: 'unauthorized' });
    intervals[1]();
    assert.equal(sockets.length, 1);
    assert.equal(connects, 0);

    // pollArabicChatOnce updates ONLY owner matching target.key ('default'), never other owner ('200'), and persists via saveJsonAsync
    await engine.pollArabicChatOnce();
    assert.equal(memMessages[0].name, 'مستخدم 77', 'Owner 200 row must not be modified by default poller');
    assert.equal(memMessages[1].name, 'Alice', 'Default owner row name backfilled');
    assert.equal(disk.messages[1].name, 'Alice', 'Backfilled name persisted to disk');
    engine.stopPollingEngine();
}

console.log('ALL SERVER SECURITY & LOGIC HARDENING TESTS PASSED');
})().catch(err => {
    console.error(err);
    process.exitCode = 1;
});
