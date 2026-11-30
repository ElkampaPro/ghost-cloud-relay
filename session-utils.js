'use strict';

const nodeCrypto = require('crypto');
const { pmMetadata } = require('./pm-metadata');

/** Extract explicit numeric/string user_id or my_id cookie value when present. */
function extractExplicitUserId(cookies) {
    if (cookies && typeof cookies === 'string') {
        const u = cookies.match(/(?:user_id|my_id)=([^;]+)/i);
        if (u) return u[1].trim();
    }
    return null;
}

/** Compare two cookie strings ignoring order and transient non-auth cookies when PHPSESSID+UID match. */
function areCookiesEquivalent(a, b) {
    if (a === b) return true;
    if (!a || !b) return (!a && !b);
    if (typeof a !== 'string' || typeof b !== 'string') return false;
    const normalize = str => str.split(';').map(s => s.trim()).filter(Boolean).sort().join('; ');
    if (normalize(a) === normalize(b)) return true;
    const phpA = a.match(/PHPSESSID=([^;]+)/i)?.[1]?.trim();
    const phpB = b.match(/PHPSESSID=([^;]+)/i)?.[1]?.trim();
    if (phpA && phpB && phpA === phpB) {
        if (extractExplicitUserId(a) === extractExplicitUserId(b)) return true;
    }
    return false;
}

/** Compute a compact deterministic prefix+hash identifier for non-numeric session credentials. */
function shortStableHash(prefix, value) {
    const trimmed = value.trim();
    try {
        return prefix + nodeCrypto.createHash('sha256').update(trimmed).digest('hex').slice(0, 12);
    } catch (_) {
        let h = 0;
        for (let i = 0; i < trimmed.length; i++) h = (Math.imul(31, h) + trimmed.charCodeAt(i)) | 0;
        return prefix + Math.abs(h).toString(16).padStart(8, '0');
    }
}

/** Derive a stable canonical account identifier from explicit userId, cookies, or token. */
function extractStableAccountId(cookies, utk, explicitUserId = null) {
    if (explicitUserId && typeof explicitUserId === 'string' && explicitUserId.trim()) {
        return explicitUserId.trim();
    }
    const uidFromCookies = extractExplicitUserId(cookies);
    if (uidFromCookies) return uidFromCookies;
    if (cookies && typeof cookies === 'string') {
        const p = cookies.match(/PHPSESSID=([^;]+)/i);
        if (p) return shortStableHash('phpsess_', p[1]);
    }
    if (utk && typeof utk === 'string' && utk.trim()) {
        return shortStableHash('utk_', utk);
    }
    return null;
}

/** Resolve durable numeric identity from a persisted session/account entry. */
function storedSessionIdentity(entry) {
    if (!entry) return null;
    return extractExplicitUserId(entry.cookies) || entry.userId ||
        (/^\d+$/.test(String(entry.accountKey || '')) ? String(entry.accountKey) : null);
}

/** Generate a random account recovery token. */
function generateRecoveryKey() {
    try {
        if (typeof crypto !== 'undefined' && crypto.randomUUID) {
            return 'rec_' + crypto.randomUUID().replace(/-/g, '');
        }
        return 'rec_' + nodeCrypto.randomBytes(16).toString('hex');
    } catch (_) {
        return 'rec_' + Date.now().toString(36) + '_' + Math.random().toString(36).slice(2) + Math.random().toString(36).slice(2);
    }
}

/** Strip HTML tags into plain text. */
function stripHtml(html) {
    if (!html) return '';
    return String(html).replace(/<[^>]*>?/gm, '').trim();
}

/** Build composite owner/peer/type/id key used for recovery deduplication. */
function getCompositeMessageKey(m) {
    if (!m) return '';
    const id = m.id !== undefined && m.id !== null ? String(m.id) : '';
    const owner = m.owner || '';
    const peerId = m.peerId !== undefined && m.peerId !== null ? String(m.peerId) : '';
    const type = m.type || '';
    return `${owner}:::${peerId}:::${type}:::${id}`;
}

/** Determine whether an incoming archive entry duplicates an existing message for the same owner. */
function isDuplicateMessage(existing, incoming) {
    if (!existing || !incoming) return false;
    const isGenericExisting = !existing.id || existing.id === '0' || existing.id === 'undefined' || existing.id === 'null';
    const isGenericIncoming = !incoming.id || incoming.id === '0' || incoming.id === 'undefined' || incoming.id === 'null';

    if (!isGenericExisting && !isGenericIncoming && String(existing.id) === String(incoming.id)) {
        if ((existing.owner || incoming.owner) && existing.owner !== incoming.owner) {
            return false;
        }
        return true;
    }
    if ((isGenericExisting || isGenericIncoming) && existing.peerId === incoming.peerId && existing.type === incoming.type && existing.owner === incoming.owner) {
        if (existing.text && incoming.text && existing.text === incoming.text && Math.abs((existing.timestamp || 0) - (incoming.timestamp || 0)) < 2500) {
            return true;
        }
    }
    return false;
}

/** Normalize a client-submitted message record for batch, sent, or incoming endpoints. */
function buildArchivedMessageItem({ safePeerId, name, message, direction, owner, fallbackIdPrefix }) {
    const sent = direction === 'sent';
    return {
        ...pmMetadata(message),
        id: message.id || (`${fallbackIdPrefix}${Date.now()}_${Math.random().toString(36).slice(2, 7)}`),
        peerId: safePeerId,
        name: name || ('مستخدم ' + safePeerId),
        avatar: message.avatar || 'default_images/avatar/default_avatar.png',
        text: message.text || stripHtml(message.html || ''),
        html: message.html || message.text || '',
        time: message.time || new Date().toLocaleTimeString('ar-EG', { hour: '2-digit', minute: '2-digit' }),
        timestamp: message.timestamp || Date.now(),
        type: sent ? 'sent' : 'received',
        synced: true,
        owner
    };
}

module.exports = {
    extractExplicitUserId,
    areCookiesEquivalent,
    extractStableAccountId,
    storedSessionIdentity,
    generateRecoveryKey,
    stripHtml,
    getCompositeMessageKey,
    isDuplicateMessage,
    buildArchivedMessageItem
};
