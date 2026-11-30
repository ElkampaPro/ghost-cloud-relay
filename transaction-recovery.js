'use strict';

/**
 * Restore pre-transaction state from an uncommitted journal on disk.
 * Works identically for synchronous startup recovery and asynchronous request recovery.
 */
async function restorePendingTransaction({
    fs,
    transactionFile,
    files,
    loadJson,
    writeFileFn,
    reconcileRecoveredMessagesList,
    getMessages,
    applyRecoveredState,
    verifyOnDisk = false
}) {
    if (!fs.existsSync(transactionFile)) {
        return { hadPending: false, ok: true, error: null };
    }
    const tx = loadJson(transactionFile, null);
    if (!tx || !tx.status) {
        return { hadPending: false, ok: true, error: null };
    }
    if (tx.status === 'committed') {
        try { fs.unlinkSync(transactionFile); } catch (_) {}
        return { hadPending: false, ok: true, error: null };
    }
    if (!tx.previous) {
        return { hadPending: true, ok: false, error: 'Pending transaction journal lacks snapshot data' };
    }

    let allRestored = true;
    const errors = [];
    const recovered = {};

    if (tx.previous.deletionCutoffs) {
        if (await writeFileFn(files.DELETION_CUTOFFS_FILE, tx.previous.deletionCutoffs)) {
            recovered.deletionCutoffs = tx.previous.deletionCutoffs;
        } else {
            allRestored = false;
            errors.push('Failed to restore deletion_cutoffs.json');
        }
    }
    if (tx.previous.accounts) {
        if (await writeFileFn(files.ACCOUNTS_FILE, tx.previous.accounts)) {
            recovered.accounts = tx.previous.accounts;
        } else {
            allRestored = false;
            errors.push('Failed to restore accounts.json');
        }
    }
    if (tx.previous.messages) {
        const currentDiskMessages = loadJson(files.MESSAGES_FILE, getMessages() || []);
        const mergedMessages = reconcileRecoveredMessagesList(tx.previous.messages, currentDiskMessages);
        if (await writeFileFn(files.MESSAGES_FILE, mergedMessages)) {
            recovered.messages = mergedMessages;
        } else {
            allRestored = false;
            errors.push('Failed to restore messages.json');
        }
    }
    if (tx.previous.session) {
        if (await writeFileFn(files.SESSION_FILE, tx.previous.session)) {
            recovered.session = tx.previous.session;
        } else {
            allRestored = false;
            errors.push('Failed to restore session.json');
        }
    }

    if (allRestored && verifyOnDisk) {
        let verified = true;
        if (tx.previous.accounts && !loadJson(files.ACCOUNTS_FILE, null)) verified = false;
        if (tx.previous.messages && !loadJson(files.MESSAGES_FILE, null)) verified = false;
        if (tx.previous.session && !loadJson(files.SESSION_FILE, null)) verified = false;
        if (!verified) {
            allRestored = false;
            errors.push('Post-recovery file verification failed');
        }
    }

    if (allRestored) {
        applyRecoveredState(recovered);
        try { fs.unlinkSync(transactionFile); } catch (_) {}
        return { hadPending: true, ok: true, txId: tx.id, error: null };
    }

    return { hadPending: true, ok: false, txId: tx.id, error: errors.join('; ') || 'Unknown recovery error' };
}

/**
 * Commit a transaction journal by unlinking it or marking it committed on disk.
 * On failure, executes rollback and marks storage degraded.
 */
async function finalizeTransactionJournal({
    fs,
    transactionFile,
    txRecord,
    saveJsonAsync,
    rollback,
    failureContext
}) {
    let committed = false;
    try {
        if (fs.existsSync(transactionFile)) {
            fs.unlinkSync(transactionFile);
        }
        committed = true;
    } catch (unlinkErr) {
        console.error(`[Transaction] Failed to unlink transaction journal after ${failureContext}:`, unlinkErr.message);
    }

    if (!committed && txRecord) {
        try {
            txRecord.status = 'committed';
            if (await saveJsonAsync(transactionFile, txRecord)) {
                committed = true;
            }
        } catch (_) {}
    }

    if (!committed) {
        await rollback();
        return {
            ok: false,
            storageHealth: {
                ok: false,
                error: `Commit journal finalization failure${failureContext ? ' on ' + failureContext : ''}: unable to clear or commit journal on disk`,
                lastIncident: new Date().toISOString()
            }
        };
    }

    return {
        ok: true,
        storageHealth: { ok: true, error: null, lastIncident: null }
    };
}

module.exports = {
    restorePendingTransaction,
    finalizeTransactionJournal
};
