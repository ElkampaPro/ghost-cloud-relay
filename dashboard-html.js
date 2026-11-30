"use strict";

/** Render the embedded RTL dashboard and mobile web viewer HTML. */
function renderDashboardHtml({ socketConnected = false } = {}) {
    return `<!DOCTYPE html>
<html dir="rtl" lang="ar">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
    <title>شبح الخاص | Ghost Cloud Chat 👻</title>
    <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css">
    <style>
        * { box-sizing: border-box; margin: 0; padding: 0; -webkit-tap-highlight-color: transparent; }
        body { font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #011c23; color: #fff; height: 100vh; display: flex; flex-direction: column; overflow: hidden; direction: rtl; }
        
        /* Login Overlay */
        #login_overlay { position: fixed; inset: 0; background: #011c23; z-index: 1000; display: flex; align-items: center; justify-content: center; padding: 20px; }
        .login_card { background: #022b35; border: 1px solid #00bcd4; border-radius: 14px; padding: 30px 24px; width: 100%; max-width: 400px; text-align: center; box-shadow: 0 10px 30px rgba(0,0,0,0.6); }
        .login_card h2 { color: #00bcd4; margin-bottom: 8px; font-size: 22px; display: flex; align-items: center; justify-content: center; gap: 8px; }
        .login_card p { color: #94a3b8; font-size: 13px; margin-bottom: 20px; line-height: 1.5; }
        .login_input { width: 100%; padding: 12px 14px; border-radius: 8px; border: 1px solid #00bcd4; background: rgba(0,0,0,0.3); color: #fff; font-size: 14px; direction: ltr; text-align: center; margin-bottom: 16px; outline: none; }
        .login_btn { width: 100%; padding: 12px; background: #00bcd4; color: #012832; border: none; border-radius: 8px; font-weight: bold; font-size: 15px; cursor: pointer; transition: 0.2s; }
        .login_btn:hover { background: #00e5ff; }

        /* Main App Header */
        header { height: 50px; background: rgb(1, 40, 50); border-bottom: 1px solid #00bcd4; display: flex; align-items: center; justify-content: space-between; padding: 0 16px; flex-shrink: 0; }
        .header_title { font-size: 16px; font-weight: bold; color: #00bcd4; display: flex; align-items: center; gap: 8px; }
        .badge_status { font-size: 11px; padding: 3px 8px; border-radius: 12px; background: #10b981; color: #fff; font-weight: bold; }
        .badge_status.offline { background: #ef4444; }
        .header_actions { display: flex; align-items: center; gap: 12px; }
        .header_btn { background: none; border: none; color: #94a3b8; font-size: 16px; cursor: pointer; }
        .header_btn:hover { color: #fff; }

        /* App Container */
        #app_container { flex: 1; display: flex; overflow: hidden; position: relative; }
        
        /* Contacts Sidebar / Pane */
        #contacts_pane { width: 340px; background: #02232b; border-left: 1px solid rgba(0,188,212,0.2); display: flex; flex-direction: column; flex-shrink: 0; }
        .search_bar { padding: 10px 12px; border-bottom: 1px solid rgba(255,255,255,0.08); }
        .search_input { width: 100%; padding: 8px 12px; border-radius: 20px; border: 1px solid rgba(0,188,212,0.3); background: rgba(0,0,0,0.25); color: #fff; font-size: 13px; outline: none; }
        #contacts_list { flex: 1; overflow-y: auto; list-style: none; }
        .contact_item { display: flex; align-items: center; gap: 12px; padding: 12px 14px; border-bottom: 1px solid rgba(255,255,255,0.05); cursor: pointer; transition: background 0.15s; }
        .contact_item:hover, .contact_item.active { background: rgba(0, 188, 212, 0.12); }
        .contact_avatar { width: 44px; height: 44px; border-radius: 50%; object-fit: cover; border: 1.5px solid #00bcd4; flex-shrink: 0; }
        .contact_info { flex: 1; min-width: 0; }
        .contact_header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 4px; }
        .contact_name { font-size: 14px; font-weight: bold; color: #fff; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
        .contact_time { font-size: 11px; color: #94a3b8; }
        .contact_snippet { font-size: 12px; color: #94a3b8; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

        /* Chat Messages Pane */
        #chat_pane { flex: 1; display: flex; flex-direction: column; background: #01181e; position: relative; }
        #chat_top { height: 50px; background: rgba(1, 40, 50, 0.95); border-bottom: 1px solid rgba(0,188,212,0.2); display: flex; align-items: center; justify-content: space-between; padding: 0 16px; }
        .chat_target_info { display: flex; align-items: center; gap: 10px; }
        .back_btn { display: none; background: none; border: none; color: #00bcd4; font-size: 18px; cursor: pointer; margin-left: 8px; }
        
        #messages_area { flex: 1; overflow-y: auto; padding: 16px; display: flex; flex-direction: column; gap: 10px; }
        
        /* Message Bubbles matching Arabic Chat exact colors */
        .msg_row { display: flex; align-items: flex-end; gap: 8px; max-width: 82%; }
        .msg_row.received { align-self: flex-start; }
        .msg_row.sent { align-self: flex-end; flex-direction: row-reverse; }
        .msg_bubble { padding: 8px 12px; border-radius: 8px; font-size: 13.5px; line-height: 1.45; word-break: break-word; }
        .msg_row.received .msg_bubble { background: rgb(51, 51, 51); color: #fff; border-radius: 6px 0 6px 6px; }
        .msg_row.sent .msg_bubble { background: rgb(0, 188, 212); color: #012832; font-weight: 500; border-radius: 0 6px 6px 6px; }
        .msg_meta { font-size: 10px; opacity: 0.7; margin-top: 4px; text-align: left; }
        .msg_row.received .msg_meta { text-align: right; }
        
        /* Audio and Media */
        audio { height: 34px; max-width: 220px; outline: none; margin-top: 4px; }
        .msg_bubble img { max-width: 100%; max-height: 240px; border-radius: 6px; cursor: pointer; }

        /* Empty placeholder */
        .empty_view { margin: auto; text-align: center; color: #64748b; padding: 30px; }
        .empty_view i { font-size: 44px; color: #00bcd4; margin-bottom: 12px; display: block; opacity: 0.6; }

        /* Responsive Breakpoints for Mobile Phones */
        @media (max-width: 768px) {
            #contacts_pane { width: 100%; position: absolute; inset: 0; z-index: 10; }
            #chat_pane { width: 100%; position: absolute; inset: 0; display: none; z-index: 20; }
            .back_btn { display: inline-block; }
            #app_container.in_chat #contacts_pane { display: none; }
            #app_container.in_chat #chat_pane { display: flex; }
        }
    </style>
</head>
<body>

    <!-- Login Overlay -->
    <div id="login_overlay">
        <div class="login_card">
            <h2><i class="fa fa-ghost"></i> شبح الخاص السحابي</h2>
            <p>أدخل المفتاح السري (Secret Key) لفتح ومزامنة محادثات الشات الخاصة بك مباشرة على هاتفك.</p>
            <input type="password" id="secret_input" class="login_input" placeholder="أدخل المفتاح السري هنا...">
            <input type="text" id="token_input" class="login_input" placeholder="رمز الحساب الموثق (إلزامي / Account Token)">
            <button id="login_btn" class="login_btn"><i class="fa fa-unlock-alt"></i> تسجيل الدخول والمزامنة</button>
        </div>
    </div>

    <!-- Main App Header -->
    <header>
        <div class="header_title">
            <span>👻 شبح الخاص (Ghost Web Viewer)</span>
            <span id="socket_badge" class="badge_status ${socketConnected ? '' : 'offline'}">${socketConnected ? '🟢 متصل بالسيرفر' : '🟡 يعمل بالسحابة'}</span>
        </div>
        <div class="header_actions">
            <button id="refresh_btn" class="header_btn" title="تحديث فوري"><i class="fa fa-sync-alt"></i></button>
            <button id="logout_btn" class="header_btn" title="تسجيل الخروج"><i class="fa fa-sign-out-alt"></i></button>
        </div>
    </header>

    <!-- App Container -->
    <div id="app_container">
        <!-- Contacts List Pane -->
        <div id="contacts_pane">
            <div class="search_bar">
                <input type="text" id="search_input" class="search_input" placeholder="🔍 بحث في جهات الاتصال...">
            </div>
            <ul id="contacts_list">
                <div class="empty_view"><i class="fa fa-spinner fa-spin"></i>جاري جلب المحادثات...</div>
            </ul>
        </div>

        <!-- Messages Pane -->
        <div id="chat_pane">
            <div id="chat_top">
                <div class="chat_target_info">
                    <button id="back_btn" class="back_btn"><i class="fa fa-arrow-right"></i></button>
                    <img id="active_avatar" class="contact_avatar" src="https://storage.arabic.chat/default_images/default_avatar.svg">
                    <div>
                        <div id="active_name" style="font-weight:bold; font-size:14px;">مستخدم</div>
                        <div style="font-size:11px; color:#00bcd4;">محادثة متزامنة مع الكمبيوتر</div>
                    </div>
                </div>
            </div>

            <div id="messages_area">
                <div class="empty_view">
                    <i class="fa fa-comments"></i>
                    اختر محادثة من القائمة لعرض الرسائل المتبادلة
                </div>
            </div>
        </div>
    </div>

    <!-- Video Modal for MP4 & YouTube playback -->
    <div id="video_modal" style="display:none; position:fixed; inset:0; background:rgba(0,0,0,0.85); z-index:10000; align-items:center; justify-content:center; flex-direction:column;">
        <div style="position:relative; width:92vw; max-width:640px; background:#181818; border-radius:12px; overflow:hidden; box-shadow:0 8px 32px rgba(0,0,0,0.7); border:1px solid #333;">
            <div style="display:flex; justify-content:space-between; align-items:center; padding:10px 16px; background:#222; color:#fff; border-bottom:1px solid #333;">
                <span style="font-size:13px; font-weight:bold;"><i class="fa fa-film" style="color:#ff9800; margin-left:6px;"></i>مشغل الفيديو السحابي</span>
                <button id="close_vid_modal" style="background:none; border:none; color:#aaa; font-size:18px; cursor:pointer;"><i class="fa fa-times"></i></button>
            </div>
            <div id="video_holder" style="width:100%; aspect-ratio:16/9; background:#000; display:flex; align-items:center; justify-content:center;">
                <video id="cloud_video" controls style="width:100%; height:100%; object-fit:contain; display:none;"></video>
                <iframe id="cloud_iframe" style="width:100%; height:100%; border:none; display:none;" allowfullscreen></iframe>
            </div>
        </div>
    </div>

    <script>
        let SECRET_KEY = localStorage.getItem('ghost_secret_key') || '';
        let ACCOUNT_TOKEN = localStorage.getItem('ghost_account_token') || '';
        let conversations = [];
        let activePeerId = null;
        let pollTimer = null;

        const loginOverlay = document.getElementById('login_overlay');
        const secretInput = document.getElementById('secret_input');
        const tokenInput = document.getElementById('token_input');
        const loginBtn = document.getElementById('login_btn');
        const appContainer = document.getElementById('app_container');
        const contactsList = document.getElementById('contacts_list');
        const searchInput = document.getElementById('search_input');
        const messagesArea = document.getElementById('messages_area');
        const backBtn = document.getElementById('back_btn');
        const activeName = document.getElementById('active_name');
        const activeAvatar = document.getElementById('active_avatar');
        const refreshBtn = document.getElementById('refresh_btn');
        const logoutBtn = document.getElementById('logout_btn');

        if (SECRET_KEY && ACCOUNT_TOKEN) {
            loginOverlay.style.display = 'none';
            initApp();
        } else {
            loginOverlay.style.display = 'flex';
        }

        loginBtn.onclick = function () {
            const key = secretInput.value.trim();
            if (!key) return alert("يرجى كتابة المفتاح السري");
            const token = tokenInput ? tokenInput.value.trim() : '';
            if (!token) return alert("يرجى إدخال رمز الحساب الموثق (Account Token)");
            SECRET_KEY = key;
            ACCOUNT_TOKEN = token;
            localStorage.setItem('ghost_secret_key', key);
            localStorage.setItem('ghost_account_token', token);
            loginOverlay.style.display = 'none';
            initApp();
        };

        logoutBtn.onclick = function () {
            if (confirm("تسجيل الخروج من لوحة الشبح؟")) {
                if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
                if (SECRET_KEY && ACCOUNT_TOKEN) {
                    fetch('/api/logout', {
                        method: 'POST',
                        headers: {
                            'Content-Type': 'application/json',
                            'x-ghost-secret': SECRET_KEY,
                            'x-ghost-token': ACCOUNT_TOKEN
                        }
                    }).catch(() => {});
                }
                localStorage.removeItem('ghost_secret_key');
                localStorage.removeItem('ghost_account_token');
                location.reload();
            }
        };

        backBtn.onclick = function () {
            appContainer.classList.remove('in_chat');
            activePeerId = null;
        };

        refreshBtn.onclick = function () {
            fetchConversations();
        };

        function initApp() {
            if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
            fetchConversations();
            pollTimer = setInterval(fetchConversations, 3500);
        }

        function fetchConversations() {
            if (!SECRET_KEY || !ACCOUNT_TOKEN) return Promise.resolve();
            const headers = {
                'x-ghost-secret': SECRET_KEY,
                'x-ghost-token': ACCOUNT_TOKEN
            };
            return fetch('/api/conversations', {
                headers: headers
            })
                .then(r => {
                    if (r.status === 401) {
                        if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
                        localStorage.removeItem('ghost_secret_key');
                        localStorage.removeItem('ghost_account_token');
                        loginOverlay.style.display = 'flex';
                        throw new Error("Invalid Secret");
                    }
                    return r.json();
                })
                .then(res => {
                    if (res && res.ok) {
                        conversations = res.conversations || [];
                        renderContactsList();
                        if (activePeerId) {
                            renderActiveMessages();
                        }
                    }
                })
                .catch(err => {
                    console.warn("Sync error:", err);
                });
        }

        function escapeClientHtml(str) {
            if (!str) return '';
            return String(str).replace(/[&<>"']/g, function(c) {
                return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
            });
        }

        function renderContactsList() {
            const q = (searchInput.value || '').trim().toLowerCase();
            const filtered = conversations.filter(c => !q || (c.name && c.name.toLowerCase().includes(q)) || c.peerId.includes(q));

            if (filtered.length === 0) {
                contactsList.innerHTML = '<div class="empty_view"><i class="fa fa-inbox"></i>لا توجد محادثات مسجلة بعد</div>';
                return;
            }

            contactsList.innerHTML = filtered.map(c => {
                const isActive = c.peerId === activePeerId;
                const rawAv = c.avatar || 'https://storage.arabic.chat/default_images/default_avatar.svg';
                const avatar = rawAv.startsWith('http') ? rawAv : ('https://www.arabic.chat/' + rawAv.replace(/^\\/+/, ''));
                const safeAvatar = escapeClientHtml(avatar);
                const safePeerId = escapeClientHtml(c.peerId);
                const safeName = escapeClientHtml(c.name || ('مستخدم ' + c.peerId));
                const safeTime = escapeClientHtml(c.lastTime || '');
                const safeSnippet = escapeClientHtml(c.lastText || 'رسالة خاصة');
                return \`
                    <li class="contact_item \${isActive ? 'active' : ''}" data-peer="\${safePeerId}">
                        <img class="contact_avatar" src="\${safeAvatar}" onerror="this.src='https://storage.arabic.chat/default_images/default_avatar.svg'">
                        <div class="contact_info">
                            <div class="contact_header">
                                <span class="contact_name">\${safeName}</span>
                                <span class="contact_time">\${safeTime}</span>
                            </div>
                            <div class="contact_snippet">\${safeSnippet}</div>
                        </div>
                    </li>
                \`;
            }).join('');
        }

        contactsList.addEventListener('click', function (e) {
            const item = e.target.closest('li.contact_item');
            if (item && item.getAttribute('data-peer')) {
                openChat(item.getAttribute('data-peer'));
            }
        });

        window.openChat = function (peerId) {
            activePeerId = peerId;
            appContainer.classList.add('in_chat');
            const target = conversations.find(c => c.peerId === peerId);
            if (target) {
                activeName.textContent = target.name || ('مستخدم ' + peerId);
                activeAvatar.src = target.avatar.startsWith('http') ? target.avatar : ('https://www.arabic.chat/' + target.avatar.replace(/^\\/+/, ''));
            }
            renderContactsList();
            renderActiveMessages(true);
        };

        function sanitizeClientHtml(htmlStr) {
            if (!htmlStr) return '';
            // If DOMParser is available (browser environment)
            if (typeof DOMParser !== 'undefined') {
                try {
                    const parser = new DOMParser();
                    const doc = parser.parseFromString(String(htmlStr), 'text/html');
                    const ALLOWED_TAGS = new Set(['div', 'span', 'p', 'b', 'strong', 'i', 'em', 'u', 's', 'strike', 'br', 'hr', 'img', 'audio', 'video', 'source', 'a']);
                    const ALLOWED_ATTRS = {
                        'img': new Set(['src', 'alt', 'class', 'style', 'width', 'height', 'loading']),
                        'audio': new Set(['src', 'controls', 'class', 'style', 'preload']),
                        'video': new Set(['src', 'controls', 'class', 'style', 'preload', 'width', 'height', 'data']),
                        'source': new Set(['src', 'type']),
                        'a': new Set(['href', 'target', 'rel', 'class', 'style', 'download']),
                        'div': new Set(['data', 'data-type', 'data-av', 'data-url']),
                        '*': new Set(['class', 'style', 'data-id', 'data-peer', 'title', 'data', 'data-url'])
                    };

                    const elements = doc.body.querySelectorAll('*');
                    elements.forEach(function (el) {
                        const tag = el.tagName.toLowerCase();
                        if (!ALLOWED_TAGS.has(tag)) {
                            el.remove();
                            return;
                        }
                        Array.from(el.attributes).forEach(function (attr) {
                            const name = attr.name.toLowerCase();
                            if (name.startsWith('on') || (!ALLOWED_ATTRS['*'].has(name) && !(ALLOWED_ATTRS[tag] && ALLOWED_ATTRS[tag].has(name)))) {
                                el.removeAttribute(attr.name);
                                return;
                            }
                            if (name === 'href' || name === 'src' || name === 'data' || name === 'data-url') {
                                const raw = attr.value.replace(/[\\x00-\\x20\\s]+/g, '').toLowerCase();
                                if (name === 'src') {
                                    const isSafe = !raw.includes(':') || raw.startsWith('http://') || raw.startsWith('https://') || raw.startsWith('blob:') || /^data:image\\/(?:png|jpe?g|gif|webp);base64,/i.test(raw) || raw.startsWith('/') || raw.startsWith('./');
                                    if (!isSafe) el.removeAttribute(attr.name);
                                } else {
                                    const isSafe = !raw.includes(':') || raw.startsWith('http://') || raw.startsWith('https://') || (name === 'href' && (raw.startsWith('mailto:') || raw.startsWith('tel:') || raw.startsWith('#'))) || raw.startsWith('/') || raw.startsWith('./');
                                    if (!isSafe) el.removeAttribute(attr.name);
                                }
                            }
                        });
                    });
                    return doc.body.innerHTML;
                } catch (e) {}
            }

            // Robust String Fallback (decodes HTML entities and validates schemes)
            let cleaned = String(htmlStr)
                .replace(/<(script|iframe|object|embed|svg|link|style|meta)[\\s\\S]*?<\\/\\1>/gi, '')
                .replace(/<(script|iframe|object|embed|svg|link|style|meta)[^>]*\\/?>/gi, '')
                .replace(/\\s*on[a-zA-Z]+\\s*=\\s*("[^"]*"|'[^']*'|[^\\s>]+)/gi, '');

            cleaned = cleaned.replace(/(href|src|data-url|data)\\s*=\\s*("([^"]*)"|'([^']*)'|([^\\s>]+))/gi, function (match, attr, fullVal, v1, v2, v3) {
                const rawVal = v1 || v2 || v3 || '';
                const decoded = rawVal.replace(/&#(x[0-9a-f]+|[0-9]+);?/gi, function (_, code) {
                    const n = code.startsWith('x') || code.startsWith('X') ? parseInt(code.slice(1), 16) : parseInt(code, 10);
                    return String.fromCharCode(n);
                }).replace(/&colon;/gi, ':').replace(/[\\x00-\\x20\\s]+/g, '').toLowerCase();

                const attrLower = attr.toLowerCase();
                if (attrLower === 'href') {
                    const isSafe = !decoded.includes(':') || decoded.startsWith('http://') || decoded.startsWith('https://') || decoded.startsWith('mailto:') || decoded.startsWith('tel:') || decoded.startsWith('#') || decoded.startsWith('/') || decoded.startsWith('./');
                    return isSafe ? \`\${attr}="\${rawVal}"\` : \`\${attr}="#"\`;
                } else if (attrLower === 'src') {
                    const isSafe = !decoded.includes(':') || decoded.startsWith('http://') || decoded.startsWith('https://') || decoded.startsWith('blob:') || /^data:image\\/(?:png|jpe?g|gif|webp);base64,/i.test(decoded) || decoded.startsWith('/') || decoded.startsWith('./');
                    return isSafe ? \`\${attr}="\${rawVal}"\` : '';
                } else {
                    const isSafe = !decoded.includes(':') || decoded.startsWith('http://') || decoded.startsWith('https://') || decoded.startsWith('/') || decoded.startsWith('./');
                    return isSafe ? \`\${attr}="\${rawVal}"\` : '';
                }
            });
            return cleaned;
        }

        function escapeHtml(str) {
            return String(str || '')
                .replace(/&/g, '&amp;')
                .replace(/</g, '&lt;')
                .replace(/>/g, '&gt;')
                .replace(/"/g, '&quot;')
                .replace(/'/g, '&#039;');
        }

        function renderActiveMessages(scrollBottom = false) {
            if (!activePeerId) return;
            const target = conversations.find(c => c.peerId === activePeerId);
            if (!target || !target.messages || target.messages.length === 0) {
                messagesArea.innerHTML = '<div class="empty_view"><i class="fa fa-comment-slash"></i>لا توجد رسائل سابقة في هذه المحادثة</div>';
                return;
            }

            messagesArea.innerHTML = target.messages.map(m => {
                const isSent = m.type === 'sent';
                let content = sanitizeClientHtml(m.html || m.text || '');
                // Fix relative images or audio URLs
                content = content.replace(/src="(?!(https?:|blob:|data:))\\/?([^"]+)"/g, 'src="https://www.arabic.chat/$2"');

                return \`
                    <div class="msg_row \${isSent ? 'sent' : 'received'}">
                        <div class="msg_bubble">
                            \${content}
                            <div class="msg_meta">\${escapeHtml(m.time || '')} \${isSent ? '✓✓' : ''}</div>
                        </div>
                    </div>
                \`;
            }).join('');

            if (scrollBottom) {
                messagesArea.scrollTop = messagesArea.scrollHeight;
            }
        }

        searchInput.oninput = function () {
            renderContactsList();
        };

        // Media Player delegation: Audio & Video
        messagesArea.addEventListener('click', function(e) {
            const playBtn = e.target.closest('.sub_play_icon, .sub_play');
            if (playBtn) {
                const subPlayer = playBtn.closest('.container_sub_player');
                const audio = subPlayer ? subPlayer.querySelector('audio') : null;
                if (audio) {
                    if (audio.paused) {
                        document.querySelectorAll('#messages_area audio').forEach(a => { if (a !== audio) a.pause(); });
                        audio.play().then(() => {
                            playBtn.innerHTML = '<i class="fa fa-pause"></i>';
                        }).catch(() => {});
                    } else {
                        audio.pause();
                        playBtn.innerHTML = '<i class="fa fa-play"></i>';
                    }
                    audio.onended = () => { playBtn.innerHTML = '<i class="fa fa-play"></i>'; };
                    audio.onpause = () => { playBtn.innerHTML = '<i class="fa fa-play"></i>'; };
                    return;
                }
            }

            const vidBtn = e.target.closest('.music_video_play, .boom_youtube, .play_video');
            if (vidBtn) {
                const container = vidBtn.closest('.container_sub_player, .msg_bubble') || vidBtn;
                const link = container.querySelector('a.uploaded_music');
                const audio = container.querySelector('audio');
                const videoUrl = vidBtn.getAttribute('data-url') || vidBtn.getAttribute('data') ||
                    (link && link.getAttribute('href')) ||
                    (audio && audio.getAttribute('src')) || '';

                if (videoUrl) {
                    openVideoModal(videoUrl);
                }
            }
        });

        function openVideoModal(url) {
            const modal = document.getElementById('video_modal');
            const v = document.getElementById('cloud_video');
            const iframe = document.getElementById('cloud_iframe');
            let parsed;
            try {
                parsed = new URL(String(url || '').trim(), window.location.origin);
            } catch (_) {
                return;
            }
            if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') return;
            const host = parsed.hostname.toLowerCase();
            let ytId = null;
            if (['youtube.com', 'www.youtube.com', 'm.youtube.com', 'youtu.be'].includes(host)) {
                if (host === 'youtu.be') {
                    const m = parsed.pathname.match(/^\\/([A-Za-z0-9_-]{11})(?:\\/|$)/);
                    if (m) ytId = m[1];
                } else if (parsed.pathname === '/watch') {
                    const id = parsed.searchParams.get('v') || '';
                    if (/^[A-Za-z0-9_-]{11}$/.test(id)) ytId = id;
                } else {
                    const m = parsed.pathname.match(/^\\/(?:shorts|embed)\\/([A-Za-z0-9_-]{11})(?:\\/|$)/);
                    if (m) ytId = m[1];
                }
                if (!ytId) return;
            }
            modal.style.display = 'flex';
            if (ytId) {
                v.style.display = 'none';
                v.src = '';
                iframe.src = 'https://www.youtube.com/embed/' + ytId;
                iframe.style.display = 'block';
            } else {
                iframe.style.display = 'none';
                iframe.src = '';
                v.src = parsed.href;
                v.style.display = 'block';
                v.play().catch(() => {});
            }
        }

        document.getElementById('close_vid_modal').onclick = function() {
            const modal = document.getElementById('video_modal');
            const v = document.getElementById('cloud_video');
            const iframe = document.getElementById('cloud_iframe');
            v.pause();
            v.removeAttribute('src');
            v.load();
            iframe.src = '';
            modal.style.display = 'none';
        };
    </script>
</body>
</html>`;
}

module.exports = { renderDashboardHtml };
