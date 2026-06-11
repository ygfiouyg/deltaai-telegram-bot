// ═══════════════════════════════════════════════════════════════════════════
// DeltaAI Telegram Bot v1.0 — Runs 24/7 on HuggingFace Spaces
// ═══════════════════════════════════════════════════════════════════════════
// Free forever • No phone needed • No credit card • No ban risk
// ═══════════════════════════════════════════════════════════════════════════

import { readFileSync, existsSync, mkdirSync, writeFileSync } from 'fs';
import { join } from 'path';

// ─── Config (all from environment variables) ──────────────────────────────
const CONFIG = {
  BOT_TOKEN: process.env.BOT_TOKEN || '',
  DELTA_AI_URL: process.env.DELTA_AI_URL || 'https://kopabdo-delta-ai.hf.space',
  DEFAULT_MODEL: process.env.DEFAULT_MODEL || 'deepseek-v3',
  BOT_LANGUAGE: process.env.BOT_LANGUAGE || 'ar',
  RATE_LIMIT_PER_MINUTE: parseInt(process.env.RATE_LIMIT_PER_MINUTE || '10'),
  DATA_DIR: process.env.DATA_DIR || '/app/data',
  PORT: parseInt(process.env.PORT || '7860'),
};

// ─── Validate ────────────────────────────────────────────────────────────
if (!CONFIG.BOT_TOKEN) {
  console.error('❌ BOT_TOKEN missing! Set it in HuggingFace Space Secrets.');
  console.error('Go to: Settings > Repository secrets > Add BOT_TOKEN');
  process.exit(1);
}

// ─── Minimal HTTP server (HuggingFace requires a port to be open) ────────
import { createServer } from 'http';

const server = createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', bot: 'running', model: CONFIG.DEFAULT_MODEL }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(`<!DOCTYPE html>
<html lang="ar" dir="rtl">
<head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>DeltaAI Telegram Bot</title>
<style>
  body{font-family:system-ui,sans-serif;background:#1a1a2e;color:#e0e0e0;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:20px}
  .card{background:rgba(255,255,255,0.05);border-radius:20px;padding:40px;max-width:400px;text-align:center;border:1px solid rgba(255,255,255,0.1)}
  .logo{font-size:32px;font-weight:700;color:#0088cc;margin-bottom:8px}
  .status{display:inline-flex;align-items:center;gap:8px;background:rgba(0,136,204,0.15);padding:8px 16px;border-radius:20px;margin:16px 0}
  .dot{width:10px;height:10px;border-radius:50%;background:#00c853;animation:pulse 2s infinite}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.4}}
  .info{color:#8b949e;font-size:14px;line-height:1.8;margin-top:16px}
</style>
</head>
<body>
<div class="card">
  <div class="logo">DeltaAI Bot</div>
  <div class="status"><div class="dot"></div>شغال 24/7</div>
  <div class="info">
    النموذج: ${CONFIG.DEFAULT_MODEL}<br>
    اللغة: ${CONFIG.BOT_LANGUAGE}<br>
    يعمل على HuggingFace Spaces
  </div>
</div>
</body>
</html>`);
});

server.listen(CONFIG.PORT, '0.0.0.0', () => {
  console.log('[HTTP] Status page running on port ' + CONFIG.PORT);
});

// ─── Data Persistence ────────────────────────────────────────────────────
const CONVERSATIONS_FILE = join(CONFIG.DATA_DIR, 'conversations.json');

if (!existsSync(CONFIG.DATA_DIR)) {
  mkdirSync(CONFIG.DATA_DIR, { recursive: true });
}

function loadSessions() {
  try {
    if (existsSync(CONVERSATIONS_FILE)) {
      return JSON.parse(readFileSync(CONVERSATIONS_FILE, 'utf-8'));
    }
  } catch (e) {
    console.warn('[Data] Failed to load:', e.message);
  }
  return {};
}

function saveSessions() {
  try {
    if (!existsSync(CONFIG.DATA_DIR)) mkdirSync(CONFIG.DATA_DIR, { recursive: true });
    writeFileSync(CONVERSATIONS_FILE, JSON.stringify(sessions, null, 2));
  } catch (e) {
    console.warn('[Data] Failed to save:', e.message);
  }
}

let sessions = loadSessions();

function getOrCreateSession(userId) {
  if (!sessions[userId]) {
    sessions[userId] = {
      model: null,
      language: CONFIG.BOT_LANGUAGE,
      messageCount: 0,
      lastActivity: Date.now(),
      createdAt: Date.now(),
    };
  }
  sessions[userId].lastActivity = Date.now();
  return sessions[userId];
}

// ─── Rate Limiter ────────────────────────────────────────────────────────
const rateLimits = new Map();

function checkRateLimit(userId) {
  const now = Date.now();
  const windowMs = 60_000;
  const timestamps = rateLimits.get(userId) || [];
  const recent = timestamps.filter(t => now - t < windowMs);
  rateLimits.set(userId, recent);
  if (recent.length >= CONFIG.RATE_LIMIT_PER_MINUTE) return false;
  recent.push(now);
  return true;
}

// ─── DeltaAI Client ─────────────────────────────────────────────────────

async function sendToDeltaAI(message, model, language) {
  const url = CONFIG.DELTA_AI_URL + '/api/chat/stream';

  const body = { message, model: model || CONFIG.DEFAULT_MODEL };
  if (language) body.language = language;

  console.log('[DeltaAI] model=' + body.model + ' msg=' + message.substring(0, 50) + '...');

  const response = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(60_000),
  });

  if (!response.ok) {
    const errorText = await response.text().catch(() => 'Unknown error');
    throw new Error('DeltaAI error ' + response.status + ': ' + errorText);
  }

  return await parseSSEStream(response);
}

async function parseSSEStream(response) {
  let content = '';
  let pdfUrl = null;
  let imageDataUrl = null;

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split('\n');
      buffer = lines.pop() || '';

      for (const line of lines) {
        const trimmed = line.trim();
        if (!trimmed || !trimmed.startsWith('data:')) continue;
        const dataStr = trimmed.slice(5).trim();
        if (dataStr === '[DONE]') continue;
        try {
          const event = JSON.parse(dataStr);
          if (event.content) content += event.content;
          if (event.fileGenResult?.fileUrl) pdfUrl = event.fileGenResult.fileUrl;
          if (event.imageDataUrl) imageDataUrl = event.imageDataUrl;
        } catch {}
      }
    }
  } finally {
    reader.releaseLock();
  }

  return { content: content.trim(), pdfUrl, imageDataUrl };
}

// ─── Split long messages ─────────────────────────────────────────────────
function splitMessage(text, maxLength = 4096) {
  if (text.length <= maxLength) return [text];
  const chunks = [];
  const lines = text.split('\n');
  let current = '';
  for (const line of lines) {
    if (current.length + line.length + 1 > maxLength) {
      if (current) chunks.push(current);
      current = line;
    } else {
      current = current ? current + '\n' + line : line;
    }
  }
  if (current) chunks.push(current);
  return chunks;
}

function cleanMarkdown(text) {
  return text.replace(/\*\*\*/g, '**').replace(/___/g, '__');
}

// ═══════════════════════════════════════════════════════════════════════════
// Start the Telegram Bot!
// ═══════════════════════════════════════════════════════════════════════════

import TelegramBot from 'node-telegram-bot-api';

const bot = new TelegramBot(CONFIG.BOT_TOKEN, {
  polling: true,
  request: { timeout: 60000 },
});

console.log('\n═══════════════════════════════════════════════════════════════');
console.log('  DeltaAI Telegram Bot — شغال 24/7 على HuggingFace!');
console.log('═══════════════════════════════════════════════════════════════\n');

bot.getMe().then(info => {
  console.log('Bot: @' + info.username);
  console.log('Model: ' + CONFIG.DEFAULT_MODEL);
  console.log('DeltaAI: ' + CONFIG.DELTA_AI_URL);
  console.log('\nجاهز! ابعت رسالة على تيليجرام\n');
}).catch(err => {
  console.error('❌ فشل الاتصال — تأكد إن BOT_TOKEN صح:', err.message);
});

// ─── /start ──────────────────────────────────────────────────────────────
bot.onText(/\/start/, (msg) => {
  const chatId = msg.chat.id;
  const name = msg.from.first_name || 'صديقي';
  getOrCreateSession(chatId);

  bot.sendMessage(chatId,
    'أهلاً ' + name + '! 👋\n\n' +
    'أنا بوت DeltaAI — أساعدك في أي سؤال!\n\n' +
    'اكتب أي حاجة وهرد عليك 💡\n\n' +
    '/نموذج — تغيير النموذج\n' +
    '/مسح — مسح المحادثة\n' +
    '/مساعدة — المساعدة'
  );
});

// ─── /مساعدة ────────────────────────────────────────────────────────────
bot.onText(/\/مساعدة/, (msg) => {
  bot.sendMessage(msg.chat.id,
    'DeltaAI Telegram Bot\n\n' +
    '/نموذج — تغيير النموذج\n' +
    '/مسح — مسح المحادثة\n' +
    '/لغة — تغيير اللغة\n' +
    '/مساعدة — المساعدة\n\n' +
    'اكتب أي سؤال وهرد عليك!'
  );
});

// ─── /نموذج ──────────────────────────────────────────────────────────────
bot.onText(/\/نموذج(.*)/, (msg, match) => {
  const chatId = msg.chat.id;
  const session = getOrCreateSession(chatId);
  const modelId = match[1].trim();

  if (!modelId) {
    bot.sendMessage(chatId,
      'النموذج الحالي: ' + (session.model || CONFIG.DEFAULT_MODEL) + '\n\n' +
      'النماذج:\n' +
      '• deepseek-v3 — سريع (افتراضي)\n' +
      '• qwen-2-5 — سريع\n' +
      '• delta-pro — خبير\n' +
      '• delta-ultra — الأقوى\n\n' +
      '/نموذج deepseek-v3'
    );
    return;
  }

  session.model = modelId;
  saveSessions();
  bot.sendMessage(chatId, 'تم تغيير النموذج إلى: ' + modelId);
});

// ─── /مسح ────────────────────────────────────────────────────────────────
bot.onText(/\/مسح/, (msg) => {
  const chatId = msg.chat.id;
  if (sessions[chatId]) {
    delete sessions[chatId];
    saveSessions();
  }
  bot.sendMessage(chatId, 'تم مسح المحادثة! ابدأ جديدة 🔄');
});

// ─── /لغة ────────────────────────────────────────────────────────────────
bot.onText(/\/لغة(.*)/, (msg, match) => {
  const chatId = msg.chat.id;
  const session = getOrCreateSession(chatId);
  const lang = match[1].trim();

  if (!lang || !['ar', 'en'].includes(lang)) {
    bot.sendMessage(chatId, 'اللغة: ' + session.language + '\n\n/لغة ar أو /لغة en');
    return;
  }

  session.language = lang;
  saveSessions();
  bot.sendMessage(chatId,
    lang === 'ar' ? 'تم تغيير اللغة إلى العربية ✅' : 'Language changed to English ✅'
  );
});

// ─── Handle text messages ────────────────────────────────────────────────
bot.on('message', async (msg) => {
  const chatId = msg.chat.id;
  const text = msg.text;

  if (!text || text.startsWith('/')) return;

  if (!checkRateLimit(chatId)) {
    bot.sendMessage(chatId, '⏳ أرسلت رسائل كتير! استنى وجرب تاني.');
    return;
  }

  const session = getOrCreateSession(chatId);
  bot.sendChatAction(chatId, 'typing');

  try {
    const result = await sendToDeltaAI(
      text,
      session.model || CONFIG.DEFAULT_MODEL,
      session.language
    );

    session.messageCount++;
    saveSessions();

    if (result.content) {
      const cleaned = cleanMarkdown(result.content);
      const chunks = splitMessage(cleaned);
      for (let i = 0; i < chunks.length; i++) {
        try {
          await bot.sendMessage(chatId, chunks[i], { parse_mode: 'Markdown' });
        } catch {
          await bot.sendMessage(chatId, chunks[i]);
        }
        if (i < chunks.length - 1) {
          bot.sendChatAction(chatId, 'typing');
          await new Promise(r => setTimeout(r, 500));
        }
      }
    }

    if (result.pdfUrl) {
      const fullUrl = result.pdfUrl.startsWith('http') ? result.pdfUrl : CONFIG.DELTA_AI_URL + result.pdfUrl;
      try {
        const res = await fetch(fullUrl);
        if (res.ok) {
          const buffer = Buffer.from(await res.arrayBuffer());
          bot.sendDocument(chatId, buffer, { caption: 'مستند مولّد', filename: 'document.pdf' });
        } else {
          bot.sendMessage(chatId, 'المستند: ' + fullUrl);
        }
      } catch {
        bot.sendMessage(chatId, 'المستند: ' + fullUrl);
      }
    }

    if (result.imageDataUrl) {
      try {
        const base64 = result.imageDataUrl.replace(/^data:image\/\w+;base64,/, '');
        const buffer = Buffer.from(base64, 'base64');
        bot.sendPhoto(chatId, buffer, { caption: 'صورة مولّدة' });
      } catch {}
    }

  } catch (error) {
    console.error('[Bot] Error:', error.message);
    bot.sendMessage(chatId, '❌ حصل خطأ. جرب تاني.');
  }
});

// ─── Error handling ──────────────────────────────────────────────────────
bot.on('polling_error', (error) => {
  console.error('[Polling] Error:', error.message);
});

process.on('uncaughtException', (error) => {
  console.error('[FATAL] Uncaught:', error.message);
});

process.on('unhandledRejection', (reason) => {
  console.error('[WARN] Rejection:', reason);
});

// Auto-save every 5 min
setInterval(saveSessions, 5 * 60_000);
