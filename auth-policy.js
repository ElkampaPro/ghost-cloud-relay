'use strict';

/**
 * Create constant-time request authentication helpers for /api/* routes.
 * Secrets are only accepted via the x-ghost-secret header, never query strings.
 */
function createAuthMiddleware({ getSecret, timingSafeEqual }) {
    /** Return true iff request carries a non-default matching x-ghost-secret header. */
    function checkAuth(req) {
        const expectedSecret = getSecret();
        if (!expectedSecret || expectedSecret === 'ghost_secret_2026') return false;
        const key = req && req.headers && req.headers['x-ghost-secret'];
        if (typeof key !== 'string' || !key || key === 'ghost_secret_2026') return false;
        const provided = Buffer.from(key, 'utf8');
        const expected = Buffer.from(expectedSecret, 'utf8');
        return provided.length === expected.length && timingSafeEqual(provided, expected);
    }

    /** Express middleware failing closed when x-ghost-secret is missing or invalid. */
    function requireAuth(req, res, next) {
        if (!checkAuth(req)) {
            const expectedSecret = getSecret();
            if (!expectedSecret || expectedSecret === 'ghost_secret_2026') {
                return res.status(401).json({ ok: false, error: 'Unauthorized: Server secret is not configured or uses insecure default' });
            }
            return res.status(401).json({ ok: false, error: 'Unauthorized: Invalid secret key' });
        }
        next();
    }

    return { checkAuth, requireAuth };
}

module.exports = { createAuthMiddleware };
