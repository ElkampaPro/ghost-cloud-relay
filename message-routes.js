'use strict';

const { buildArchivedMessageItem, isDuplicateMessage } = require('./session-utils');
const { finalizeTransactionJournal } = require('./transaction-recovery');

/**
 * Register message sync, ingestion, deletion, and conversation query routes.
 * Shares single-message archival and journal finalization logic across endpoints.
 */
function registerMessageRoutes(app, deps) {
    const {
        fs,
        requireAuth,
        storageRoute,
        getOwnerId,
        getMessages,
        setMessages,
        getOwnerSeqCounters,
        setOwnerSeqCounters,
        rollbackOwnerSeq,
        getDeviceCursors,
        setDeviceCursors,
        getDeletionCutoffs,
        setDeletionCutoffs,
        getStorageHealth,
        setStorageHealth,
        getServerEpoch,
        nextOwnerSeq,
        isPeerTombstoned,
        applyRetentionPolicy,
        saveJsonAsync,
        recordIncomingToPendingTransaction,
        loadJson,
        files
    } = deps;

    /** Persist a single normalized sent or incoming message safely under lock. */
    async function handleSingleMessage(req, res, direction) {
        const { peerId, name, message } = req.body;
        if (!peerId || !message) {
            return res.status(400).json({ ok: false, error: 'Missing peerId or message' });
        }

        const safePeerId = String(peerId).replace(/["'<>]/g, '').slice(0, 64);
        const currentOwner = await getOwnerId(req);
        if (!currentOwner || currentOwner.startsWith('unauthorized_')) {
            return res.status(401).json({ ok: false, error: 'Unauthorized: account token is required or invalid' });
        }

        const item = buildArchivedMessageItem({
            safePeerId,
            name,
            message,
            direction,
            owner: currentOwner,
            fallbackIdPrefix: direction === 'sent' ? 'msg_sent_' : 'msg_in_'
        });

        if (isPeerTombstoned(currentOwner, safePeerId, item.timestamp)) {
            return res.json({ ok: true, data: item, tombstoned: true });
        }

        const messages = getMessages();
        if (!messages.some(m => isDuplicateMessage(m, item))) {
            const previousCounters = typeof getOwnerSeqCounters === 'function' ? { ...getOwnerSeqCounters() } : null;
            item.seq = await nextOwnerSeq(currentOwner);
            const candidate = [...messages, item];
            const trimmed = applyRetentionPolicy(candidate);
            if (!await saveJsonAsync(files.MESSAGES_FILE, trimmed)) {
                if (typeof rollbackOwnerSeq === 'function' && previousCounters) {
                    await rollbackOwnerSeq(previousCounters);
                } else if (previousCounters && files.OWNER_SEQUENCES_FILE) {
                    await saveJsonAsync(files.OWNER_SEQUENCES_FILE, previousCounters).catch(() => false);
                    if (typeof setOwnerSeqCounters === 'function') setOwnerSeqCounters(previousCounters);
                }
                return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write messages file' });
            }
            setMessages(trimmed);
            await recordIncomingToPendingTransaction(item);
            const label = direction === 'sent' ? 'sent' : 'incoming';
            console.log(`[Ghost Cloud] Two-Way Sync: Recorded ${label} message (id: ${item.id}, seq: ${item.seq})`);
        }

        res.json({ ok: true, data: item });
    }

    // 3. Sync Messages (Multi-Device Safe: Monotonic seq_id & Device Cursors)
    app.get('/api/sync', requireAuth, storageRoute(async (req, res) => {
        const currentOwner = await getOwnerId(req);
        if (!currentOwner || currentOwner.startsWith('unauthorized_')) {
            return res.status(401).json({
                ok: false,
                count: 0,
                messages: [],
                error: 'Unauthorized: valid account token is required',
                serverTime: Date.now()
            });
        }
        const serverEpoch = getServerEpoch();
        const getAll = req.query.all !== 'false';
        const since = parseInt(req.query.since || '0', 10);
        const hasAfterSeq = req.query.after_seq !== undefined || req.query.since_seq !== undefined;
        const rawAfterSeq = req.query.after_seq !== undefined ? req.query.after_seq : req.query.since_seq;
        const afterSeq = hasAfterSeq ? Number(rawAfterSeq) : null;
        if (hasAfterSeq && (typeof rawAfterSeq !== 'string' || !/^\d+$/.test(rawAfterSeq) || !Number.isSafeInteger(afterSeq))) {
            return res.status(400).json({ ok: false, error: 'Invalid after_seq: expected a safe non-negative integer' });
        }
        const clientEpoch = req.query.epoch ? String(req.query.epoch).trim() : null;
        const epochMismatch = Boolean(clientEpoch && clientEpoch !== String(serverEpoch).trim());

        const ownerMessages = getMessages().filter(m => Boolean(m.owner) && m.owner === currentOwner);
        const currentSeq = getOwnerSeqCounters()[currentOwner] || 0;

        let resultMsgs = [];
        let snapshotRequired = false;

        if (epochMismatch) {
            snapshotRequired = true;
            resultMsgs = [...ownerMessages];
        } else if (afterSeq !== null && !isNaN(afterSeq)) {
            if (afterSeq > currentSeq) {
                snapshotRequired = true;
                resultMsgs = [...ownerMessages];
            } else if (ownerMessages.length > 0) {
                let minSeq = Infinity;
                for (const message of ownerMessages) {
                    const seq = typeof message.seq === 'number' ? message.seq : 1;
                    if (seq < minSeq) minSeq = seq;
                }
                if (afterSeq > 0 && afterSeq < minSeq - 1) {
                    snapshotRequired = true;
                    resultMsgs = [...ownerMessages];
                } else {
                    resultMsgs = ownerMessages.filter(m => (m.seq || 0) > afterSeq);
                }
            }
        } else if (getAll) {
            resultMsgs = since > 0 ? ownerMessages.filter(m => m.timestamp > since) : [...ownerMessages];
        } else {
            resultMsgs = ownerMessages.filter(m => !m.synced && (since === 0 || m.timestamp > since));
        }

        res.json({
            ok: true,
            count: resultMsgs.length,
            messages: resultMsgs,
            epoch: serverEpoch,
            current_seq: currentSeq,
            snapshot_required: snapshotRequired,
            serverTime: Date.now()
        });
    }));

    // 3.1 Per-Device Cursor Acknowledgement API (Zero-Seen Safe)
    app.post('/api/sync/ack', requireAuth, storageRoute(async (req, res) => {
        const currentOwner = await getOwnerId(req);
        if (!currentOwner || currentOwner.startsWith('unauthorized_')) {
            return res.status(401).json({ ok: false, error: 'Unauthorized: valid account token is required' });
        }

        const { device_id, ack_seq, epoch } = req.body || {};
        const safeDeviceId = typeof device_id === 'string' ? device_id.trim() : '';
        if (!/^[a-zA-Z0-9._:-]{1,128}$/.test(safeDeviceId)) {
            return res.status(400).json({ ok: false, error: 'Invalid device_id' });
        }

        const parsedAckSeq = Number(ack_seq);
        if (!Number.isSafeInteger(parsedAckSeq) || parsedAckSeq < 0) {
            return res.status(400).json({ ok: false, error: 'Invalid ack_seq: must be a safe non-negative integer' });
        }

        const ownerSeqCounters = getOwnerSeqCounters();
        const currentOwnerSeq = ownerSeqCounters[currentOwner] || 0;
        if (parsedAckSeq > currentOwnerSeq) {
            return res.status(400).json({ ok: false, error: 'Invalid ack_seq: cannot exceed current_seq', current_seq: currentOwnerSeq });
        }

        const serverEpoch = getServerEpoch();
        const deviceCursors = getDeviceCursors();
        const cursorKey = `${currentOwner}:${safeDeviceId}`;
        const prevCursor = deviceCursors[cursorKey] || {};
        const epochMismatch = Boolean(epoch && String(epoch).trim() !== String(serverEpoch).trim());
        if (epochMismatch) {
            return res.status(409).json({
                ok: false,
                error: 'Stale server epoch; pull a fresh snapshot before acknowledging',
                epoch: serverEpoch,
                epoch_mismatch: true,
                current_seq: currentOwnerSeq
            });
        }

        const prevAckSeq = String(prevCursor.epoch) === String(serverEpoch) ? (Number(prevCursor.ack_seq) || 0) : 0;
        const finalAckSeq = Math.max(prevAckSeq, parsedAckSeq);

        if (String(prevCursor.epoch) === String(serverEpoch) && prevAckSeq === finalAckSeq) {
            return res.json({
                ok: true,
                device_id: safeDeviceId,
                ack_seq: finalAckSeq,
                epoch: serverEpoch,
                epoch_mismatch: false,
                current_seq: currentOwnerSeq
            });
        }

        const nextCursor = { ack_seq: finalAckSeq, last_sync: Date.now(), epoch: serverEpoch };
        const candidateCursors = Object.assign({}, deviceCursors, { [cursorKey]: nextCursor });
        if (!await saveJsonAsync(files.DEVICE_CURSORS_FILE, candidateCursors)) {
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to update device cursor' });
        }
        setDeviceCursors(candidateCursors);

        res.json({
            ok: true,
            device_id: safeDeviceId,
            ack_seq: finalAckSeq,
            epoch: serverEpoch,
            epoch_mismatch: false,
            current_seq: getOwnerSeqCounters()[currentOwner] || 0
        });
    }));

    // 4. Record a bounded group of queued messages with one durable write.
    app.post('/api/messages/batch', requireAuth, storageRoute(async (req, res) => {
        const rows = req.body && req.body.items;
        if (!Array.isArray(rows) || rows.length < 1 || rows.length > 50) {
            return res.status(400).json({ ok: false, error: 'items must contain between 1 and 50 messages' });
        }
        const currentOwner = await getOwnerId(req);
        if (!currentOwner || currentOwner.startsWith('unauthorized_')) {
            return res.status(401).json({ ok: false, error: 'Unauthorized: account token is required or invalid' });
        }

        const prepared = [];
        for (let index = 0; index < rows.length; index++) {
            const row = rows[index];
            const message = row && row.message;
            const direction = row && row.type;
            if (!row || !row.peerId || !message || !['sent', 'incoming'].includes(direction)) {
                return res.status(400).json({ ok: false, error: `Invalid message at index ${index}` });
            }
            const safePeerId = String(row.peerId).replace(/["'<>]/g, '').slice(0, 64);
            if (!safePeerId) {
                return res.status(400).json({ ok: false, error: `Invalid peerId at index ${index}` });
            }
            prepared.push(buildArchivedMessageItem({
                safePeerId,
                name: row.name,
                message,
                direction,
                owner: currentOwner,
                fallbackIdPrefix: `msg_${direction === 'sent' ? 'sent' : 'in'}_${index}_`
            }));
        }

        const accepted = [];
        const inserted = [];
        const tombstoned = [];
        let candidate = getMessages();
        const previousCounters = getOwnerSeqCounters();
        let nextSeq = Number(previousCounters[currentOwner] || 0);

        for (const item of prepared) {
            if (isPeerTombstoned(currentOwner, item.peerId, item.timestamp)) {
                tombstoned.push(String(item.id));
                continue;
            }
            if (candidate.some(existing => isDuplicateMessage(existing, item))) {
                accepted.push(String(item.id));
                continue;
            }
            item.seq = ++nextSeq;
            candidate = [...candidate, item];
            accepted.push(String(item.id));
            inserted.push(item);
        }

        const trimmed = applyRetentionPolicy(candidate);
        if (inserted.length) {
            const candidateCounters = Object.assign({}, previousCounters, { [currentOwner]: nextSeq });
            if (!await saveJsonAsync(files.OWNER_SEQUENCES_FILE, candidateCounters)) {
                return res.status(500).json({ ok: false, error: 'Persistence failure: unable to reserve message sequences' });
            }
            setOwnerSeqCounters(candidateCounters);
        }
        if (!await saveJsonAsync(files.MESSAGES_FILE, trimmed)) {
            if (inserted.length) {
                await saveJsonAsync(files.OWNER_SEQUENCES_FILE, previousCounters);
                setOwnerSeqCounters(previousCounters);
            }
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to write message batch' });
        }
        setMessages(trimmed);
        for (const item of inserted) await recordIncomingToPendingTransaction(item);
        res.json({ ok: true, accepted, tombstoned, count: rows.length });
    }));

    app.post('/api/messages/sent', requireAuth, storageRoute((req, res) => handleSingleMessage(req, res, 'sent')));
    app.post('/api/messages/incoming', requireAuth, storageRoute((req, res) => handleSingleMessage(req, res, 'incoming')));

    // 4.1 Delete Peer Messages API (Tombstone / Contact Deletion Sync)
    app.post('/api/messages/delete-peer', requireAuth, storageRoute(async (req, res) => {
        const { peerId, beforeTimestamp } = req.body;
        if (!peerId) {
            return res.status(400).json({ ok: false, error: 'Missing peerId parameter' });
        }
        const cutoff = Number(beforeTimestamp);
        if (!cutoff || isNaN(cutoff) || cutoff <= 0) {
            return res.status(400).json({ ok: false, error: 'Missing or invalid beforeTimestamp cutoff parameter' });
        }
        const safePeerId = String(peerId).replace(/["'<>]/g, '').slice(0, 64);
        const currentOwner = await getOwnerId(req);
        if (!currentOwner || currentOwner.startsWith('unauthorized_')) {
            return res.status(401).json({ ok: false, error: 'Unauthorized: account token is required or invalid' });
        }

        if (fs.existsSync(files.TRANSACTION_FILE)) {
            const existingTx = loadJson(files.TRANSACTION_FILE, null);
            if (existingTx && existingTx.status && existingTx.status !== 'committed') {
                return res.status(503).json({
                    ok: false,
                    error: 'Cannot process deletion: an uncommitted transaction is pending recovery',
                    storageHealth: getStorageHealth()
                });
            }
        }

        const deletionCutoffs = getDeletionCutoffs();
        const cutoffKey = `${currentOwner}:${safePeerId}`;
        const existingCutoff = Number(deletionCutoffs[cutoffKey] || 0);
        const updatedCutoffs = { ...deletionCutoffs };
        let cutoffsChanged = false;
        if (cutoff > existingCutoff) {
            updatedCutoffs[cutoffKey] = cutoff;
            cutoffsChanged = true;
        }

        const snapshotMessages = [...getMessages()];
        const snapshotCutoffs = { ...deletionCutoffs };

        const txRecord = {
            id: 'tx_del_' + Date.now() + '_' + Math.random().toString(36).slice(2, 6),
            type: 'delete_peer',
            status: 'pending',
            timestamp: new Date().toISOString(),
            previous: { deletionCutoffs: snapshotCutoffs, messages: snapshotMessages }
        };
        if (!await saveJsonAsync(files.TRANSACTION_FILE, txRecord)) {
            return res.status(500).json({ ok: false, error: 'Persistence failure: unable to create deletion transaction journal' });
        }

        if (cutoffsChanged) {
            if (!await saveJsonAsync(files.DELETION_CUTOFFS_FILE, updatedCutoffs)) {
                try { if (fs.existsSync(files.TRANSACTION_FILE)) fs.unlinkSync(files.TRANSACTION_FILE); } catch (_) {}
                return res.status(500).json({ ok: false, error: 'Persistence failure while saving deletion cutoff tombstone' });
            }
            setDeletionCutoffs(updatedCutoffs);
        }

        const beforeCount = snapshotMessages.length;
        const filtered = snapshotMessages.filter(m => {
            const isTarget = String(m.peerId) === safePeerId && (m.owner === currentOwner);
            if (!isTarget) return true;
            return (Number(m.timestamp) || 0) > cutoff;
        });
        if (!await saveJsonAsync(files.MESSAGES_FILE, filtered)) {
            if (cutoffsChanged) {
                if (!await saveJsonAsync(files.DELETION_CUTOFFS_FILE, snapshotCutoffs)) {
                    // Keep the durable cutoff in memory and the pending journal
                    // on disk so runtime/startup recovery can finish the rollback.
                    const degraded = {
                        ok: false,
                        error: 'Deletion rollback failure: deletion_cutoffs.json could not be restored; pending recovery required',
                        lastIncident: new Date().toISOString()
                    };
                    setStorageHealth(degraded);
                    return res.status(500).json({
                        ok: false,
                        error: 'Persistence failure while deleting peer messages and restoring deletion cutoff',
                        storageHealth: degraded
                    });
                }
                setDeletionCutoffs(snapshotCutoffs);
            }
            try { if (fs.existsSync(files.TRANSACTION_FILE)) fs.unlinkSync(files.TRANSACTION_FILE); } catch (_) {}
            return res.status(500).json({ ok: false, error: 'Persistence failure while deleting peer messages' });
        }
        setMessages(filtered);

        const finalized = await finalizeTransactionJournal({
            fs,
            transactionFile: files.TRANSACTION_FILE,
            txRecord,
            saveJsonAsync,
            failureContext: 'delete',
            rollback: async () => {
                if (cutoffsChanged) {
                    await saveJsonAsync(files.DELETION_CUTOFFS_FILE, snapshotCutoffs);
                    setDeletionCutoffs(snapshotCutoffs);
                }
                await saveJsonAsync(files.MESSAGES_FILE, snapshotMessages);
                setMessages(snapshotMessages);
            }
        });
        setStorageHealth(finalized.storageHealth);
        if (!finalized.ok) {
            return res.status(500).json({
                ok: false,
                error: 'Persistence failure: delete transaction could not be safely committed on disk',
                storageHealth: finalized.storageHealth
            });
        }

        console.log(`[Ghost Cloud] Deleted ${beforeCount - filtered.length} messages for peer ${safePeerId} (cutoff: ${cutoff})`);
        res.json({ ok: true, deleted: beforeCount - filtered.length, cutoff });
    }));

    // 5. Get Full Conversations (For Mobile Web Viewer)
    app.get('/api/conversations', requireAuth, storageRoute(async (req, res) => {
        const currentOwner = await getOwnerId(req);
        if (!currentOwner || currentOwner.startsWith('unauthorized_')) {
            return res.status(401).json({ ok: false, error: 'Unauthorized: valid account token is required', count: 0, conversations: [] });
        }
        const ownerMessages = getMessages().filter(m => Boolean(m.owner) && m.owner === currentOwner);
        const map = {};
        ownerMessages.forEach(m => {
            if (!map[m.peerId]) {
                map[m.peerId] = {
                    peerId: m.peerId,
                    name: m.name || ('مستخدم ' + m.peerId),
                    avatar: m.avatar || 'default_images/avatar/default_avatar.png',
                    lastTime: m.time,
                    lastTimestamp: m.timestamp,
                    lastText: m.text,
                    messages: []
                };
            }
            if (m.name && m.name !== ('مستخدم ' + m.peerId)) map[m.peerId].name = m.name;
            if (m.avatar && m.avatar !== 'default_images/avatar/default_avatar.png') map[m.peerId].avatar = m.avatar;
            map[m.peerId].messages.push(m);
        });

        const convs = Object.values(map).map(c => {
            c.messages.sort((a, b) => {
                const tA = Number(a.timestamp) || 0;
                const tB = Number(b.timestamp) || 0;
                if (tA && tB && Math.abs(tA - tB) > 2000) return tA - tB;
                const idA = parseInt(String(a.id).replace(/\D/g, ''), 10) || 0;
                const idB = parseInt(String(b.id).replace(/\D/g, ''), 10) || 0;
                if (idA && idB && idA !== idB) return idA - idB;
                return tA - tB;
            });
            const last = c.messages[c.messages.length - 1];
            if (last) {
                c.lastTime = last.time;
                c.lastTimestamp = last.timestamp;
                c.lastText = last.text;
            }
            return c;
        }).sort((a, b) => (b.lastTimestamp || 0) - (a.lastTimestamp || 0));
        res.json({ ok: true, count: convs.length, conversations: convs });
    }));
}

module.exports = { registerMessageRoutes };
