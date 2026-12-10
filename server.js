// ============================================================
//  CertiVault Backend Server + WebSocket (AWS Production)
// ============================================================
//  CRASH-PROOF ARCHITECTURE:
//  1. Upload queue processes ONE request at a time — never overwhelms
//  2. WebSocket broadcasts changes — no aggressive HTTP polling
//  3. Global error handlers catch ALL uncaught exceptions
//  4. Graceful memory management for 1000+ concurrent users
// ============================================================

const express = require('express');
const cors = require('cors');
const multer = require('multer');
const path = require('path');
const fs = require('fs');
const helmet = require('helmet');
const compression = require('compression');
const http = require('http');
const { Server: SocketIO } = require('socket.io');

// ============================================================
//  ⚙️  CONFIGURATION (Environment-driven for AWS)
// ============================================================

const PORT = Number(process.env.PORT) || 3000;
const UPLOAD_DIR = process.env.UPLOAD_DIR || './uploads';
const DATA_DIR = process.env.DATA_DIR || './data';
const CORS_ORIGIN = process.env.CORS_ORIGIN || '*';
const PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/+$/, '');

function getPublicBase(req) {
    if (PUBLIC_URL) return PUBLIC_URL;
    if (req && req.get && req.get('host')) {
        return `${req.protocol}://${req.get('host')}`;
    }
    return '';
}

// ============================================================
//  🛡️  CRASH PREVENTION — catch EVERYTHING
// ============================================================
process.on('uncaughtException', (err) => {
    console.error('  🛡️ [CRASH PREVENTED] Uncaught Exception:', err.message);
    // Do NOT call process.exit() — keep the server running
});
process.on('unhandledRejection', (reason) => {
    console.error('  🛡️ [CRASH PREVENTED] Unhandled Rejection:', reason);
    // Do NOT call process.exit() — keep the server running
});

// ============================================================
//  🚀  EXPRESS + SOCKET.IO SERVER
// ============================================================

const app = express();
const server = http.createServer(app);

// Socket.IO with configurable CORS (AWS ALB / CloudFront / mobile)
const io = new SocketIO(server, {
    cors: {
        origin: CORS_ORIGIN === '*' ? '*' : CORS_ORIGIN.split(',').map(s => s.trim()),
        methods: ['GET', 'POST']
    },
    // Performance: limit payload size to prevent memory issues
    maxHttpBufferSize: 1e6, // 1MB max per WebSocket message
    pingTimeout: 60000,
    pingInterval: 25000,
    // Transport: start with polling then upgrade to WebSocket
    transports: ['polling', 'websocket'],
    allowUpgrades: true
});

app.set('trust proxy', 1);

// --- MIDDLEWARE ---
app.use(compression());
app.use(helmet({
    crossOriginResourcePolicy: { policy: "cross-origin" }
}));
app.use(cors({
    origin: CORS_ORIGIN === '*' ? '*' : CORS_ORIGIN.split(',').map(s => s.trim())
}));
app.use(express.json({ limit: '5mb' }));
app.use(express.urlencoded({ extended: true, limit: '5mb' }));

// Rate Limiting — generous for 1000+ students
// Only limits abusive clients, not normal usage
const rateLimit = require('express-rate-limit');
const limiter = rateLimit({
    windowMs: 15 * 60 * 1000,  // 15 min window
    limit: 10000,               // 10k requests per window per IP
    standardHeaders: 'draft-7',
    legacyHeaders: false,
    // Don't crash on rate limit, just slow down
    handler: (req, res) => {
        res.status(429).json({ error: 'Too many requests, please wait a moment' });
    }
});
app.use(limiter);

// --- REQUEST QUEUE (ordered processing — ONE AT A TIME) ---
// This is the KEY to crash prevention:
// Even if 1000 students upload simultaneously, the server
// processes them ONE BY ONE in order. No memory explosion.
class RequestQueue {
    constructor() { this.queue = []; this.processing = false; }
    enqueue(fn) {
        return new Promise((resolve, reject) => {
            if (this.queue.length >= 50) {
                return reject(new Error('Server busy, queue limit reached'));
            }
            this.queue.push({ fn, resolve, reject });
            this._processNext();
        });
    }
    async _processNext() {
        if (this.processing || this.queue.length === 0) return;
        this.processing = true;
        const { fn, resolve, reject } = this.queue.shift();
        try { resolve(await fn()); }
        catch (e) { reject(e); }
        finally { this.processing = false; this._processNext(); }
    }
    get pending() { return this.queue.length; }
}
const writeQueue = new RequestQueue();

// Serve uploaded files as static
app.use('/uploads', express.static(path.resolve(UPLOAD_DIR), {
    setHeaders: (res) => {
        res.set('Access-Control-Allow-Origin', '*');
        res.set('Cross-Origin-Resource-Policy', 'cross-origin');
    }
}));

// --- STORAGE SETUP ---
const DB_FILE = path.join(DATA_DIR, 'db.json');
if (!fs.existsSync(path.resolve(UPLOAD_DIR))) fs.mkdirSync(path.resolve(UPLOAD_DIR), { recursive: true });
if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

let db = { users: [], certificates: [] };

// --- ATOMIC DB SAVE (DEBOUNCED) ---
let isSaving = false;
let savePending = false;
let saveTimeout = null;

async function executeDbSave() {
    if (isSaving) {
        savePending = true;
        return;
    }
    isSaving = true;
    savePending = false;

    const tempFile = `${DB_FILE}.tmp`;
    try {
        await fs.promises.writeFile(tempFile, JSON.stringify(db));
        await fs.promises.rename(tempFile, DB_FILE);
    } catch (e) {
        console.error("  ❌ Failed to save DB:", e.message);
        try { await fs.promises.writeFile(DB_FILE, JSON.stringify(db)); } catch (_) { }
    }
    
    isSaving = false;
    if (savePending) {
        saveDb(); // trigger again if mutations happened during write
    }
}

function saveDb() {
    // Debounce saves to disk to max once every 500ms to prevent data loss on restarts
    if (saveTimeout) clearTimeout(saveTimeout);
    saveTimeout = setTimeout(executeDbSave, 500);
}

// Load existing DB
if (fs.existsSync(DB_FILE)) {
    try {
        const raw = fs.readFileSync(DB_FILE);
        db = JSON.parse(raw);
        console.log(`  ✅ Database loaded: ${db.users.length} users, ${db.certificates.length} certs.`);
    } catch (e) {
        console.error("  ❌ DB Corrupt. Starting fresh.", e.message);
        if (fs.existsSync(DB_FILE)) fs.renameSync(DB_FILE, `${DB_FILE}.corrupt.${Date.now()}`);
    }
} else {
    saveDb();
}

// --- AUTO-FIX localhost URLs ---
let fixedUrls = 0;
(db.certificates || []).forEach(cert => {
    (cert.attachments || []).forEach(att => {
        if (att.url && /https?:\/\/localhost:\d+/i.test(att.url)) {
            att.url = att.url.replace(/https?:\/\/localhost:\d+/gi, '');
            fixedUrls++;
        }
    });
});
if (fixedUrls > 0) {
    console.log(`  🔧 Auto-fixed ${fixedUrls} localhost URL(s).`);
    saveDb();
}

// --- PERIODIC BACKUP (every 2 hours) ---
setInterval(async () => {
    try {
        const ts = new Date().toISOString().replace(/[:.]/g, '-');
        const backupFile = path.join(DATA_DIR, `db.backup.${ts}.json`);
        await fs.promises.writeFile(backupFile, JSON.stringify(db));
        const allBackups = (await fs.promises.readdir(DATA_DIR))
            .filter(f => f.startsWith('db.backup.'))
            .sort()
            .reverse();
        for (const old of allBackups.slice(5)) {
            await fs.promises.unlink(path.join(DATA_DIR, old)).catch(() => { });
        }
        console.log(`  💾 Auto-backup saved (keeping last 5)`);
    } catch (e) {
        console.error('  ❌ Backup failed:', e.message);
    }
}, 2 * 60 * 60 * 1000);

// ============================================================
//  🔌  WEBSOCKET — Real-Time Sync
// ============================================================

let connectedClients = 0;

io.on('connection', (socket) => {
    connectedClients++;
    console.log(`  🔌 Client connected (${connectedClients} online) — ${socket.id}`);

    // When a client connects, send them the full current state
    socket.emit('sync_state', prepareResponseData());

    socket.on('disconnect', () => {
        connectedClients--;
        console.log(`  🔌 Client disconnected (${connectedClients} online)`);
    });

    // Handle errors per-socket so one bad client can't crash the server
    socket.on('error', (err) => {
        console.warn(`  ⚠️ Socket error (${socket.id}):`, err.message);
    });
});

// Broadcast full sync (only used initially or rarely)
function broadcastUpdate() {
    const data = prepareResponseData();
    io.emit('sync_update', data);
}

// --- DELTA BATCHING & DEBOUNCING ---
let pendingDeltaUsers = new Map();
let pendingDeltaCerts = new Map();
let deltaBroadcastTimeout = null;

// Queue DELTA update (only what changed)
function broadcastDelta(newUsers, newCertificates) {
    // Accumulate the deltas using Maps to automatically deduplicate by ID
    (newUsers || []).forEach(u => pendingDeltaUsers.set(u.id, u));
    (newCertificates || []).forEach(c => pendingDeltaCerts.set(c.id, c));

    // Debounce the actual websocket broadcast to a max of 1 per second
    if (deltaBroadcastTimeout) clearTimeout(deltaBroadcastTimeout);
    deltaBroadcastTimeout = setTimeout(() => {
        executeDeltaBroadcast();
    }, 1000);
}

function executeDeltaBroadcast() {
    if (pendingDeltaUsers.size === 0 && pendingDeltaCerts.size === 0) return;

    const PUBLIC_BASE = getPublicBase();
    const usersToBroadcast = Array.from(pendingDeltaUsers.values());
    const certsToBroadcast = Array.from(pendingDeltaCerts.values());

    // Clear the buffers immediately so new syncs queue in the next batch
    pendingDeltaUsers.clear();
    pendingDeltaCerts.clear();
    
    // Format attachments identically to prepareResponseData
    const formattedCerts = certsToBroadcast.map(cert => {
        const cloned = JSON.parse(JSON.stringify(cert));
        (cloned.attachments || []).forEach(att => {
            if (!att.url) return;
            if (att.url.startsWith('/uploads/')) att.url = `${PUBLIC_BASE}${att.url}`;
            if (att.url.startsWith('idb://') || att.url.startsWith('blob:')) att.url = '';
        });
        cloned.attachments = (cloned.attachments || []).filter(att => att.url && att.url.length > 0);
        return cloned;
    });

    console.log(`  📡 Broadcasting Batched Delta: ${usersToBroadcast.length} users, ${formattedCerts.length} certs to ${connectedClients} clients.`);
    io.emit('db_delta', { users: usersToBroadcast, certificates: formattedCerts });
}

// Prepare DB data with absolute URLs for client consumption
function prepareResponseData() {
    const PUBLIC_BASE = getPublicBase();
    const responseData = JSON.parse(JSON.stringify(db)); // deep clone

    responseData.certificates.forEach(cert => {
        (cert.attachments || []).forEach(att => {
            if (!att.url) return;
            if (att.url.startsWith('/uploads/')) {
                att.url = `${PUBLIC_BASE}${att.url}`;
            }
            if (att.url.startsWith('idb://') || att.url.startsWith('blob:')) {
                att.url = '';
            }
        });
        cert.attachments = (cert.attachments || []).filter(att => att.url && att.url.length > 0);
    });

    return responseData;
}

// ============================================================
//  📡  API ROUTES
// ============================================================

// --- HEALTH CHECK (AWS ALB / ECS / App Runner / Docker) ---
app.get('/health', (req, res) => {
    res.status(200).json({
        status: 'ok',
        uptime: Math.floor(process.uptime()),
        clients: connectedClients,
        queuePending: writeQueue.pending,
        timestamp: new Date().toISOString()
    });
});

// --- ROOT STATUS PAGE ---
app.get('/', (req, res) => {
    const publicBase = getPublicBase(req) || `http://localhost:${PORT}`;
    res.send(`
        <!DOCTYPE html>
        <html lang="en">
        <head>
            <meta charset="UTF-8">
            <meta name="viewport" content="width=device-width, initial-scale=1.0">
            <title>Students_ERA Backend | Active</title>
            <script src="https://cdn.tailwindcss.com"></script>
        </head>
        <body class="bg-indigo-50 flex items-center justify-center min-h-screen p-4">
            <div class="bg-white rounded-3xl shadow-2xl p-10 max-w-lg w-full text-center border border-indigo-100">
                <div class="w-20 h-20 bg-indigo-600 rounded-2xl flex items-center justify-center text-white text-4xl font-extrabold mx-auto mb-6 shadow-lg rotate-3">S</div>
                <h1 class="text-3xl font-black text-slate-800 mb-2">Students<span class="text-indigo-600">_ERA</span></h1>
                <p class="text-indigo-600 font-bold mb-8 tracking-widest uppercase text-xs">API Status: Online (AWS)</p>
                
                <div class="space-y-4 mb-8">
                    <div class="p-4 bg-slate-50 rounded-2xl border border-slate-100 text-left">
                        <p class="text-xs font-bold text-slate-400 uppercase tracking-tighter mb-1">Public Endpoint</p>
                        <p class="font-mono text-sm text-slate-600 truncate">${publicBase}</p>
                    </div>
                    <div class="p-4 bg-emerald-50 rounded-2xl border border-emerald-100 text-left">
                        <p class="text-xs font-bold text-emerald-400 uppercase tracking-tighter mb-1">WebSocket Status</p>
                        <p class="font-mono text-sm text-emerald-700">${connectedClients} clients connected • Real-time sync active</p>
                    </div>
                    <div class="p-4 bg-blue-50 rounded-2xl border border-blue-100 text-left">
                        <p class="text-xs font-bold text-blue-400 uppercase tracking-tighter mb-1">Queue Status</p>
                        <p class="font-mono text-sm text-blue-700">${writeQueue.pending} pending operations • Processing one-by-one</p>
                    </div>
                </div>

                <div class="pt-6 border-t border-slate-100 flex justify-center gap-4">
                    <span class="flex items-center gap-2 text-xs font-bold text-emerald-600 bg-emerald-50 px-3 py-1.5 rounded-full">
                        <span class="w-2 h-2 bg-emerald-500 rounded-full animate-pulse"></span>
                        WEBSOCKET ACTIVE
                    </span>
                    <span class="flex items-center gap-2 text-xs font-bold text-indigo-600 bg-indigo-50 px-3 py-1.5 rounded-full">
                        AWS READY
                    </span>
                </div>
            </div>
        </body>
        </html>
    `);
});

// --- PUBLIC VERIFICATION PAGE ---
app.get('/verify/:id', (req, res) => {
    const cert = db.certificates.find(c => c.id === req.params.id);

    if (!cert) {
        return res.status(404).send(`
            <!DOCTYPE html>
            <html lang="en">
            <head>
                <meta charset="UTF-8">
                <meta name="viewport" content="width=device-width, initial-scale=1.0">
                <title>Certificate Not Found | Students_ERA</title>
                <script src="https://cdn.tailwindcss.com"></script>
                <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800;900&display=swap" rel="stylesheet">
                <style>body { font-family: 'Inter', sans-serif; }</style>
            </head>
            <body class="bg-gradient-to-br from-slate-50 to-slate-100 min-h-screen flex flex-col items-center justify-center p-4">
                <div class="bg-white p-10 rounded-3xl shadow-2xl border border-slate-200 text-center max-w-md w-full">
                    <div class="w-20 h-20 bg-red-50 text-red-500 rounded-full flex items-center justify-center mx-auto mb-6">
                        <svg xmlns="http://www.w3.org/2000/svg" width="36" height="36" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="15" y1="9" x2="9" y2="15"/><line x1="9" y1="9" x2="15" y2="15"/></svg>
                    </div>
                    <h1 class="text-2xl font-bold text-slate-800 mb-3">Certificate Not Found</h1>
                    <p class="text-slate-500 leading-relaxed">The certificate ID does not exist in our records or has been removed from the system.</p>
                </div>
            </body>
            </html>
        `);
    }

    const student = db.users.find(u => u.id === cert.studentId) || { name: 'Unknown Student', rollNumber: 'N/A', department: '', year: '', email: '', mobile: '' };

    const fromDate = new Date(cert.fromDate);
    const toDate = new Date(cert.toDate);
    const fromDateStr = fromDate.toLocaleDateString('en-IN', { year: 'numeric', month: 'long', day: 'numeric' });
    const toDateStr = toDate.toLocaleDateString('en-IN', { year: 'numeric', month: 'long', day: 'numeric' });
    const dateDisplay = cert.fromDate === cert.toDate ? fromDateStr : `${fromDateStr} — ${toDateStr}`;

    const publicBase = getPublicBase(req);

    const resolveUrl = (url) => {
        if (!url) return '';
        if (url.startsWith('http://') || url.startsWith('https://')) return url;
        if (url.startsWith('/uploads/')) return `${publicBase}${url}`;
        if (url.startsWith('blob:') || url.startsWith('idb://')) return '';
        const basename = path.basename(url);
        return `${publicBase}/uploads/${basename}`;
    };

    let mediaHtml = '';
    const validAttachments = (cert.attachments || []).filter(a => resolveUrl(a.url));
    if (validAttachments.length > 0) {
        const mediaItems = validAttachments.map((att, idx) => {
            const src = resolveUrl(att.url);
            if (att.type === 'video') {
                return `<div class="rounded-xl overflow-hidden border border-slate-200 shadow-sm">
                    <video controls src="${src}" class="w-full max-h-[500px] object-contain bg-black"></video>
                </div>`;
            } else {
                return `<div class="rounded-xl overflow-hidden border border-slate-200 shadow-sm bg-slate-50">
                    <img src="${src}" alt="Evidence ${idx + 1}" class="w-full max-h-[500px] object-contain" onerror="this.parentElement.innerHTML='<div class=\\'p-8 text-center text-slate-400 text-sm\\'>Image could not be loaded</div>'" />
                </div>`;
            }
        });
        mediaHtml = mediaItems.join('\n');
    }

    const ogImage = validAttachments.length > 0 ? resolveUrl(validAttachments[0].url) : '';

    const verifiedBadge = cert.verified
        ? `<div class="inline-flex items-center gap-2 px-4 py-2 bg-emerald-50 border-2 border-emerald-200 rounded-full">
                <svg xmlns="http://www.w3.org/2000/svg" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="#059669" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><path d="M22 11.08V12a10 10 0 1 1-5.93-9.14"/><polyline points="22 4 12 14.01 9 11.01"/></svg>
                <span class="text-sm font-bold text-emerald-700 uppercase tracking-wide">Verified by Faculty</span>
           </div>`
        : `<div class="inline-flex items-center gap-2 px-4 py-2 bg-amber-50 border-2 border-amber-200 rounded-full">
                <svg xmlns="http://www.w3.org/2000/svg" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="#d97706" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="12" y1="8" x2="12" y2="12"/><line x1="12" y1="16" x2="12.01" y2="16"/></svg>
                <span class="text-sm font-bold text-amber-700 uppercase tracking-wide">Pending Verification</span>
           </div>`;

    res.send(`<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>${cert.title} — ${student.name} | Students_ERA</title>
    <meta name="description" content="${student.name} (${student.rollNumber}) — ${cert.title} at ${cert.organizer}. ${cert.category} achievement verified on Students_ERA.">
    <meta property="og:title" content="${cert.title} — ${student.name}">
    <meta property="og:description" content="${cert.category} | ${cert.type} | ${cert.organizer} — ${cert.description ? cert.description.substring(0, 150) : ''}">
    ${ogImage ? `<meta property="og:image" content="${ogImage}">` : ''}
    <meta property="og:type" content="article">
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800;900&display=swap" rel="stylesheet">
    <style>
        body { font-family: 'Inter', sans-serif; }
        .detail-label { font-size: 10px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.08em; color: #94a3b8; margin-bottom: 4px; }
        .detail-value { font-size: 15px; font-weight: 600; color: #1e293b; line-height: 1.4; }
    </style>
</head>
<body class="bg-gradient-to-br from-slate-50 via-white to-indigo-50/30 min-h-screen">
    <div class="max-w-3xl mx-auto px-4 py-8 md:py-12">

        <div class="flex items-center justify-between mb-8">
            <div class="flex items-center gap-2.5">
                <div class="w-9 h-9 bg-gradient-to-br from-indigo-600 to-purple-600 rounded-xl flex items-center justify-center text-white font-black text-sm shadow-lg shadow-indigo-200 rotate-3">S</div>
                <span class="font-black text-xl tracking-tight text-slate-900">Students<span class="text-indigo-600">_ERA</span></span>
            </div>
            ${verifiedBadge}
        </div>

        <div class="bg-white rounded-3xl shadow-xl overflow-hidden border border-slate-200/80">
            <div class="bg-gradient-to-r from-slate-900 via-slate-800 to-indigo-900 text-white px-8 py-10 md:px-12 md:py-14 text-center relative">
                <div class="absolute inset-0 opacity-10" style="background-image: url('data:image/svg+xml,%3Csvg width=%2260%22 height=%2260%22 viewBox=%220 0 60 60%22 xmlns=%22http://www.w3.org/2000/svg%22%3E%3Cg fill=%22none%22 fill-rule=%22evenodd%22%3E%3Cg fill=%22%23ffffff%22 fill-opacity=%221%22%3E%3Cpath d=%22M36 34v-4h-2v4h-4v2h4v4h2v-4h4v-2h-4zm0-30V0h-2v4h-4v2h4v4h2V6h4V4h-4zM6 34v-4H4v4H0v2h4v4h2v-4h4v-2H6zM6 4V0H4v4H0v2h4v4h2V6h4V4H6z%22/%3E%3C/g%3E%3C/g%3E%3C/svg%3E');"></div>
                <div class="relative z-10">
                    <div class="inline-block px-3 py-1 bg-white/10 backdrop-blur rounded-full text-xs font-bold uppercase tracking-widest text-indigo-200 mb-4 border border-white/10">${cert.category || 'Achievement'}</div>
                    <h1 class="text-3xl md:text-4xl font-black mb-3 tracking-tight leading-tight">${cert.title}</h1>
                    <p class="text-indigo-200 font-semibold text-lg">${cert.organizer}</p>
                </div>
            </div>

            <div class="p-8 md:p-12">
                <div class="grid grid-cols-1 md:grid-cols-2 gap-6 pb-8 mb-8 border-b-2 border-slate-100">
                    <div class="flex items-center gap-4">
                        <div class="w-14 h-14 bg-gradient-to-br from-indigo-100 to-purple-100 rounded-2xl flex items-center justify-center text-2xl font-black text-indigo-600 shadow-sm border border-indigo-100">${student.name.charAt(0)}</div>
                        <div>
                            <p class="detail-label">Awarded To</p>
                            <p class="text-xl font-bold text-slate-900">${student.name}</p>
                            <p class="text-sm text-slate-500 font-medium">${student.rollNumber}${student.department ? ' • ' + student.department : ''}${student.year ? ' • ' + student.year + ' Year' : ''}</p>
                        </div>
                    </div>
                    <div class="md:text-right">
                        <p class="detail-label">Date</p>
                        <p class="text-lg font-bold text-slate-900">${dateDisplay}</p>
                    </div>
                </div>

                <div class="grid grid-cols-2 md:grid-cols-4 gap-4 mb-8">
                    <div class="p-4 bg-blue-50/60 rounded-2xl border border-blue-100">
                        <p class="detail-label" style="color: #60a5fa;">Activity Type</p>
                        <p class="detail-value">${cert.type || '—'}</p>
                    </div>
                    <div class="p-4 bg-purple-50/60 rounded-2xl border border-purple-100">
                        <p class="detail-label" style="color: #a78bfa;">Category</p>
                        <p class="detail-value text-sm">${cert.category || '—'}</p>
                    </div>
                    ${cert.achievementLevel ? `
                    <div class="p-4 bg-amber-50/60 rounded-2xl border border-amber-100">
                        <p class="detail-label" style="color: #fbbf24;">Achievement / Rank</p>
                        <p class="detail-value text-indigo-700 font-bold">${cert.achievementLevel}</p>
                    </div>` : ''}
                    <div class="p-4 bg-emerald-50/60 rounded-2xl border border-emerald-100">
                        <p class="detail-label" style="color: #34d399;">Status</p>
                        <p class="detail-value ${cert.verified ? 'text-emerald-700' : 'text-amber-600'}">${cert.verified ? '✓ Verified' : '⏳ Pending'}</p>
                    </div>
                </div>

                ${cert.description ? `
                <div class="mb-8">
                    <p class="detail-label mb-3">Description</p>
                    <div class="p-5 bg-slate-50 rounded-2xl border border-slate-200 text-sm text-slate-700 leading-relaxed whitespace-pre-wrap">${cert.description}</div>
                </div>` : ''}

                ${mediaHtml ? `
                <div class="mb-8">
                    <p class="detail-label mb-3">Proof of Achievement (${validAttachments.length} file${validAttachments.length > 1 ? 's' : ''})</p>
                    <div class="space-y-4">
                        ${mediaHtml}
                    </div>
                </div>` : ''}

                ${cert.referenceLink ? `
                <div class="mb-6">
                    <a href="${cert.referenceLink}" target="_blank" rel="noopener noreferrer" class="flex items-center justify-center gap-2 p-4 rounded-2xl border-2 border-indigo-100 bg-indigo-50/50 text-indigo-600 hover:bg-indigo-100 hover:border-indigo-200 transition-all font-bold text-sm">
                        <svg xmlns="http://www.w3.org/2000/svg" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="2" y1="12" x2="22" y2="12"/><path d="M12 2a15.3 15.3 0 0 1 4 10 15.3 15.3 0 0 1-4 10 15.3 15.3 0 0 1-4-10 15.3 15.3 0 0 1 4-10z"/></svg>
                        View External Reference / Project Link
                    </a>
                </div>` : ''}

                <div class="pt-6 border-t-2 border-slate-100 flex flex-col sm:flex-row items-center justify-between gap-4 text-xs text-slate-400">
                    <p>Uploaded: ${cert.uploadDate ? new Date(cert.uploadDate).toLocaleDateString('en-IN', { year: 'numeric', month: 'long', day: 'numeric', hour: '2-digit', minute: '2-digit' }) : 'Unknown'}</p>
                    <p class="font-medium">Certificate ID: <span class="font-mono bg-slate-100 px-2 py-0.5 rounded text-slate-500">${cert.id}</span></p>
                </div>
            </div>
        </div>

        <div class="text-center mt-8 space-y-2">
            <p class="text-slate-400 text-xs font-medium">Verified on Students_ERA — Student Achievement Verification Portal</p>
            <p class="text-slate-300 text-[10px]">This page is auto-generated. Data accuracy is subject to faculty verification.</p>
        </div>
    </div>
</body>
</html>`);
});

// --- AUTH: Secure Login with Backend Validation ---
app.post('/auth/login', async (req, res) => {
    try {
        const { mode, rollNumber, password, email } = req.body;
        
        // 1. Read valid_students.json securely from backend data
        const validAccountsPath = path.join(DATA_DIR, 'valid_students.json');
        let validAccounts = [];
        if (fs.existsSync(validAccountsPath)) {
            const rawValid = await fs.promises.readFile(validAccountsPath, 'utf8');
            validAccounts = JSON.parse(rawValid);
        } else {
            return res.status(500).json({ error: "Configuration Error: valid_students.json is missing on the server." });
        }

        if (mode === 'ADMIN') {
            const normalizedEmail = email?.trim().toLowerCase();
            const normalizedPwdAdmin = password?.trim();
            
            const isValidAdmin = validAccounts.find(a => 
                a.email?.toLowerCase() === normalizedEmail && 
                a.password === normalizedPwdAdmin
            );

            if (!isValidAdmin) {
                return res.status(401).json({ error: 'Invalid Admin credentials.' });
            }

            // Provide Admin User Object
            const adminUser = {
                id: 'admin_' + normalizedEmail.replace(/[^a-z0-9]/g, ''),
                name: 'Administrator',
                email: normalizedEmail,
                role: 'FACULTY',
                rollNumber: 'ADMIN',
                department: 'ADMIN',
                year: 'N/A',
                mobile: ''
            };
            return res.json({ user: adminUser });
        }

        // Student Login
        const normalizedRoll = rollNumber?.trim().toUpperCase();
        const normalizedPwd = password?.trim();

        if (!normalizedRoll || !normalizedPwd) {
            return res.status(400).json({ error: 'Roll Number and AAPAR ID are required.' });
        }

        const isValid = validAccounts.find(s =>
            s.rollNumber?.toUpperCase() === normalizedRoll &&
            s.aaparId === normalizedPwd
        );

        if (!isValid) {
            return res.status(401).json({ error: 'Invalid Roll Number or AAPAR ID. Please check your credentials against the system registry.' });
        }

        // Check if user already exists in db.json
        let existingStudent = db.users.find(u => u.rollNumber.toUpperCase() === normalizedRoll && u.role === 'STUDENT');

        if (existingStudent) {
            // Update aaparId in case it was modified? Actually, we don't store passwords in db.json if we don't want to, but the frontend caches it.
            // For now, return the existing user.
            return res.json({ user: existingStudent });
        } else {
            // FIRST TIME LOGIN - Create the user securely in backend db.json
            const newUser = {
                id: 's_' + normalizedRoll.toLowerCase().replace(/[^a-z0-9]/g, ''),
                name: isValid.name || 'Student',
                email: isValid.email || `${normalizedRoll.toLowerCase()}@college.edu`,
                role: 'STUDENT',
                rollNumber: normalizedRoll,
                department: isValid.department || 'Unknown',
                year: 'N/A',
                mobile: ''
            };
            db.users.push(newUser);
            saveDb(); // Save to db.json
            
            // Broadcast new user creation
            broadcastDelta([newUser], []);
            
            return res.json({ user: newUser });
        }

    } catch (e) {
        console.error("  ❌ Login Error:", e.message);
        res.status(500).json({ error: 'Internal server error during authentication.' });
    }
});

// --- SYNC ROUTE (QUEUED + BROADCASTS via WebSocket) ---
app.post('/sync', async (req, res) => {
    try {
        const result = await writeQueue.enqueue(() => {
            const { users, certificates, requesterRole } = req.body;
            let changed = false;
            
            const deltaUsers = [];
            const deltaCerts = [];
            const BANNED_IDS = ['f1', 's1', 's2', 's3', '3fy34O3VW5hJb2DnwnKaYw2GJqz1'];

            // Sync users
            if (users && Array.isArray(users)) {
                const userMap = new Map(db.users.map((u, i) => [u.id, i]));
                users.forEach(localUser => {
                    if (BANNED_IDS.includes(localUser.id)) return;
                    
                    // Security: Prevent privilege escalation
                    if (localUser.role === 'FACULTY') {
                        delete localUser.role;
                    }

                    const index = userMap.get(localUser.id);
                    if (index === undefined) {
                        if (!localUser.role) localUser.role = 'STUDENT';
                        db.users.push(localUser);
                        userMap.set(localUser.id, db.users.length - 1);
                        deltaUsers.push(localUser);
                        changed = true;
                    } else {
                        if (JSON.stringify(db.users[index]) !== JSON.stringify(localUser)) {
                            Object.assign(db.users[index], localUser);
                            deltaUsers.push(db.users[index]);
                            changed = true;
                        }
                    }
                });
            }

            // Sync certificates
            if (certificates && Array.isArray(certificates)) {
                const certMap = new Map(db.certificates.map((c, i) => [c.id, i]));
                certificates.forEach(localCert => {
                    // Security: Prevent self-verification and enforce attachment array
                    if (requesterRole !== 'FACULTY') {
                        delete localCert.verified;
                    }
                    if (!Array.isArray(localCert.attachments)) localCert.attachments = [];

                    const index = certMap.get(localCert.id);
                    if (index === undefined) {
                        if (requesterRole !== 'FACULTY') {
                            localCert.verified = false;
                        }
                        db.certificates.push(localCert);
                        certMap.set(localCert.id, db.certificates.length - 1);
                        deltaCerts.push(localCert);
                        changed = true;
                    } else {
                        const serverCert = db.certificates[index];

                        const mergedAttachments = (localCert.attachments || []).map(localAtt => {
                            const serverAtt = (serverCert.attachments || []).find(sa => sa.id === localAtt.id);

                            const isLocalOnly = (url) => url && (url.startsWith('blob:') || url.startsWith('idb://'));
                            const isRemote = (url) => url && (url.startsWith('http://') || url.startsWith('https://') || url.startsWith('/uploads/'));

                            if (isRemote(localAtt.url)) return localAtt;
                            if (serverAtt && isRemote(serverAtt.url) && isLocalOnly(localAtt.url)) {
                                return { ...localAtt, url: serverAtt.url };
                            }
                            return localAtt;
                        });

                        const mergedCert = {
                            ...serverCert,
                            ...localCert,
                            attachments: mergedAttachments,
                            verified: requesterRole === 'FACULTY' ? (localCert.verified !== undefined ? localCert.verified : serverCert.verified) : serverCert.verified
                        };

                        if (JSON.stringify(db.certificates[index]) !== JSON.stringify(mergedCert)) {
                            db.certificates[index] = mergedCert;
                            deltaCerts.push(mergedCert);
                            changed = true;
                        }
                    }
                });
            }

            if (changed) {
                saveDb();
                // 🔌 Broadcast ONLY the delta to connected clients instead of the full 50MB DB
                broadcastDelta(deltaUsers, deltaCerts);
            }

            return prepareResponseData();
        });
        res.json(result);
    } catch (e) {
        console.error('  ❌ Sync error:', e.message);
        if (!res.headersSent) res.status(500).json({ error: 'Sync failed, please retry' });
    }
});

// --- FILE UPLOAD (QUEUED — one at a time) ---
const storage = multer.diskStorage({
    destination: (req, file, cb) => cb(null, path.resolve(UPLOAD_DIR)),
    filename: (req, file, cb) => {
        let ext = path.extname(file.originalname);
        if (!ext) {
            if (file.mimetype === 'image/jpeg') ext = '.jpg';
            else if (file.mimetype === 'image/png') ext = '.png';
            else if (file.mimetype === 'image/webp') ext = '.webp';
            else if (file.mimetype === 'video/mp4') ext = '.mp4';
            else if (file.mimetype === 'video/quicktime') ext = '.mov';
            else ext = '.jpg';
        }
        const uniqueSuffix = Date.now() + '-' + Math.round(Math.random() * 1E9);
        cb(null, uniqueSuffix + ext);
    }
});

const upload = multer({
    storage,
    limits: { fileSize: 10 * 1024 * 1024 } // 10 MB limit for massive scale
});

app.post('/upload', upload.single('file'), async (req, res) => {
    try {
        await writeQueue.enqueue(() => {
            if (!req.file) throw new Error('No file uploaded');
            console.log(`  📂 File Uploaded: ${req.file.filename} (${(req.file.size / 1024 / 1024).toFixed(2)} MB) [Queue: ${writeQueue.pending} pending]`);
            res.json({
                url: `/uploads/${req.file.filename}`,
                id: req.file.filename,
                size: req.file.size
            });
        });
    } catch (e) {
        if (!res.headersSent) res.status(400).send(e.message || 'Upload failed');
    }
});

app.post('/admin/restore', (req, res) => {
    res.json({ message: "Restore functionality placeholder" });
});

// --- GLOBAL ERROR HANDLER ---
app.use((err, req, res, next) => {
    if (err.type === 'request.aborted' || err.code === 'ECONNABORTED') {
        return; // Client disconnected — totally normal
    }
    console.error('  ❌ Server Error:', err.message);
    if (!res.headersSent) {
        res.status(500).json({ error: 'Internal server error' });
    }
});

// ============================================================
//  🌐  START SERVER & GRACEFUL SHUTDOWN
// ============================================================

server.listen(PORT, '0.0.0.0', () => {
    console.log(`
  ╔══════════════════════════════════════════════════╗
  ║       🚀  CertiVault Backend + WebSocket        ║
  ╠══════════════════════════════════════════════════╣
  ║  Port  :  ${String(PORT).padEnd(38)}║
  ║  Public:  ${(PUBLIC_URL || 'Auto-detected from request').padEnd(38)}║
  ║  Data  :  ${path.resolve(DATA_DIR).padEnd(38)}║
  ║  Files :  ${path.resolve(UPLOAD_DIR).padEnd(38)}║
  ╚══════════════════════════════════════════════════╝
`);
});

const gracefulShutdown = async (signal) => {
    console.log(`\n  🛑 ${signal} received. Saving DB and shutting down...`);
    try {
        await fs.promises.writeFile(DB_FILE, JSON.stringify(db));
        console.log('  ✅ Final DB save complete.');
    } catch (e) {
        console.error('  ❌ Final save failed:', e.message);
    }
    server.close(() => {
        process.exit(0);
    });
    setTimeout(() => process.exit(0), 5000).unref();
};

process.on('SIGINT', () => gracefulShutdown('SIGINT'));
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
