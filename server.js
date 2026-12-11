import express from 'express';
import multer from 'multer';
import crypto from 'node:crypto';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { pipeline } from 'node:stream/promises';
import { Readable } from 'node:stream';
import 'dotenv/config';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
const PORT = Number(process.env.PORT || 3000);
const KLING_BASE = 'https://api-singapore.klingai.com';
const KLING_API_KEY = process.env.KLING_API_KEY || '';
const BARQ_ACCESS_PASSWORD = process.env.BARQ_ACCESS_PASSWORD || '';
const PUBLIC_BASE_URL = (process.env.PUBLIC_BASE_URL || '').replace(/\/$/, '');
const videoDir = path.join(__dirname, 'storage', 'videos');
const referenceDir = path.join(__dirname, 'storage', 'references');

await fsp.mkdir(videoDir, { recursive: true });
await fsp.mkdir(referenceDir, { recursive: true });
app.disable('x-powered-by');
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  res.setHeader('Permissions-Policy', 'camera=(), microphone=(), geolocation=()');
  next();
});
app.use(express.json({ limit: '1mb' }));
app.use('/api', (_req, res, next) => { res.setHeader('Cache-Control', 'no-store'); next(); });
app.use('/videos', express.static(videoDir, { fallthrough: false, setHeaders: (res) => res.setHeader('Cache-Control', 'public, max-age=86400') }));
app.use('/references', express.static(referenceDir, { fallthrough: false, setHeaders: (res) => res.setHeader('Cache-Control', 'public, max-age=86400') }));

const upload = multer({
  dest: referenceDir,
  limits: { fileSize: 15 * 1024 * 1024, files: 8 },
  fileFilter: (_req, file, cb) => {
    const allowed = new Set(['image/jpeg', 'image/png']);
    cb(allowed.has(file.mimetype) ? null : new Error('ارفع صور JPG أو PNG فقط.'), allowed.has(file.mimetype));
  }
});

function secureEquals(a, b) {
  const aa = Buffer.from(String(a || ''));
  const bb = Buffer.from(String(b || ''));
  return aa.length === bb.length && aa.length > 0 && crypto.timingSafeEqual(aa, bb);
}
function requireBarqAccess(req, res, next) {
  if (!BARQ_ACCESS_PASSWORD) return res.status(503).json({ message: 'الخادم غير مكتمل: اضبط BARQ_ACCESS_PASSWORD في ملف .env.' });
  if (!secureEquals(req.get('X-BARQ-ACCESS'), BARQ_ACCESS_PASSWORD)) return res.status(401).json({ message: 'رمز تشغيل برق غير صحيح أو غير موجود.' });
  next();
}
const generationWindowMs = 60 * 60 * 1000;
const maxGenerationsPerHour = Math.max(1, Math.min(20, Number(process.env.BARQ_MAX_GENERATIONS_PER_HOUR || 3)));
const generationUsage = new Map();
function limitGenerationRequests(req, res, next) {
  const now = Date.now();
  const key = req.ip || req.socket.remoteAddress || 'unknown';
  const current = generationUsage.get(key) || { startedAt: now, count: 0 };
  if (now - current.startedAt >= generationWindowMs) {
    current.startedAt = now;
    current.count = 0;
  }
  if (current.count >= maxGenerationsPerHour) {
    return res.status(429).json({ message: `وصلت إلى الحد التجريبي (${maxGenerationsPerHour} طلبات توليد في الساعة من هذا الاتصال). جرّب لاحقاً.` });
  }
  current.count += 1;
  generationUsage.set(key, current);
  if (generationUsage.size > 5000) {
    for (const [savedKey, value] of generationUsage) {
      if (now - value.startedAt >= generationWindowMs) generationUsage.delete(savedKey);
    }
  }
  next();
}

function requireKling(res) {
  if (!KLING_API_KEY) {
    res.status(503).json({ message: 'مفتاح Kling غير مضبوط. أضف KLING_API_KEY في ملف .env على الخادم.' });
    return false;
  }
  return true;
}
function safeTaskId(value) {
  return typeof value === 'string' && /^[A-Za-z0-9_-]{5,100}$/.test(value);
}
function apiErrorMessage(body, status) {
  const detail = body?.message || body?.msg || body?.error || `Kling API HTTP ${status}`;
  return String(detail).slice(0, 700);
}
async function klingRequest(url, options = {}) {
  const response = await fetch(url, {
    ...options,
    headers: {
      Authorization: `Bearer ${KLING_API_KEY}`,
      Accept: 'application/json',
      ...(options.headers || {})
    },
    signal: AbortSignal.timeout(45000)
  });
  let data;
  try { data = await response.json(); } catch { data = {}; }
  if (!response.ok || (typeof data.code === 'number' && data.code !== 0)) {
    const error = new Error(apiErrorMessage(data, response.status));
    error.status = response.status >= 400 && response.status < 500 ? 400 : 502;
    throw error;
  }
  return data;
}
function compilePrompt(body) {
  const supplied = typeof body.prompt === 'string' ? body.prompt.trim() : '';
  if (supplied.length >= 30) return supplied.slice(0, 24000);
  const shots = Array.isArray(body.shots) ? body.shots.slice(0, 10) : [];
  const duration = Math.min(30, Math.max(3, Number(body.targetSeconds) || 15));
  const lines = [
    `Create one complete ${duration}-second photorealistic premium commercial video.`,
    `Brand: ${String(body.brand || 'unspecified').slice(0, 120)}. Product: ${String(body.product || 'unspecified').slice(0, 180)}.`,
    `Product benefit: ${String(body.benefit || 'show the product clearly without inventing claims').slice(0, 500)}.`,
    `Audience: ${String(body.audience || 'general audience')}. Goal: ${String(body.goal || 'brand awareness')}.`,
    `Art direction: ${JSON.stringify(body.visual || {})}.`,
    'Create a cohesive, edited sequence with clear visual progression, not a slideshow. Keep the product design, packaging, proportions and color consistent. Do not invent claims, labels, prices, subtitles or fake logos. Leave clean space for accurate post-production text.'
  ];
  let time = 0;
  for (const [index, shot] of shots.entries()) {
    const seconds = Math.max(1, Number(shot.seconds) || 4);
    const end = Math.min(duration, time + seconds);
    lines.push(`Shot ${index + 1}, ${time}-${end}s: ${String(shot.name || '').slice(0, 120)}. ${String(shot.prompt || '').slice(0, 2500)}`);
    time = end;
  }
  lines.push(`Audio direction: ${body.audio?.voice === 'silent' ? 'no music and no voice-over; only subtle natural ambience' : 'generate synchronized native audio and natural sound design'}. Music mood: ${String(body.audio?.music || 'cinematic instrumental')}. Do not imitate copyrighted songs.`);
  return lines.join('\n\n').slice(0, 10000);
}

app.get('/api/status', (_req, res) => {
  res.json({
    ok: true,
    provider: 'Kling 4.0 Official API',
    providerConfigured: Boolean(KLING_API_KEY),
    accessConfigured: Boolean(BARQ_ACCESS_PASSWORD),
    publicUploadsConfigured: Boolean(PUBLIC_BASE_URL && /^https:\/\//i.test(PUBLIC_BASE_URL)),
    note: 'Configuration presence only; provider key validity and available credits are confirmed by a real generation request.'
  });
});

app.post('/api/reference-upload', requireBarqAccess, (req, res, next) => {
  if (!PUBLIC_BASE_URL || !/^https:\/\//i.test(PUBLIC_BASE_URL)) {
    return res.status(400).json({ message: 'رفع الصور المرجعية يحتاج عنوان خادم عام يبدأ بـ HTTPS في PUBLIC_BASE_URL. جرّب التوليد النصي أولاً أو شغّل المنصة على استضافة عامة.' });
  }
  upload.array('images', 8)(req, res, async (err) => {
    if (err) return res.status(400).json({ message: err.message || 'تعذر رفع الصور.' });
    try {
      const results = [];
      for (const file of (req.files || [])) {
        const ext = file.mimetype === 'image/jpeg' ? '.jpg' : file.mimetype === 'image/png' ? '.png' : '.webp';
        const name = `${crypto.randomUUID()}${ext}`;
        const target = path.join(referenceDir, name);
        await fsp.rename(file.path, target);
        results.push({ id: `Image${results.length + 1}`, url: `${PUBLIC_BASE_URL}/references/${name}` });
      }
      if (!results.length) return res.status(400).json({ message: 'لم يتم استلام صور صالحة.' });
      res.json({ images: results });
    } catch (error) { next(error); }
  });
});

app.post('/api/video/create', requireBarqAccess, limitGenerationRequests, async (req, res, next) => {
  try {
    if (!requireKling(res)) return;
    const body = req.body || {};
    const product = String(body.product || '').trim();
    if (!product) return res.status(400).json({ message: 'اسم المنتج مطلوب.' });
    const duration = Math.min(30, Math.max(3, Math.round(Number(body.targetSeconds) || 15)));
    const resolution = ['720p', '1080p', '4k'].includes(body.resolution) ? body.resolution : '1080p';
    const ratios = new Set(['21:9', '16:9', '9:16', '1:1', '4:3', '3:4']);
    const aspectRatio = ratios.has(body.ratio) ? body.ratio : '9:16';
    let prompt = compilePrompt(body);
    const requestedReferences = Array.isArray(body.referenceImages) ? body.referenceImages.slice(0, 8) : [];
    const validReferences = [];
    for (const image of requestedReferences) {
      const url = String(image?.url || '');
      let parsed;
      try { parsed = new URL(url); } catch { continue; }
      if (parsed.protocol !== 'https:' || !PUBLIC_BASE_URL || parsed.origin !== new URL(PUBLIC_BASE_URL).origin || !parsed.pathname.startsWith('/references/')) continue;
      validReferences.push(url);
    }
    if (validReferences.length) {
      prompt += `\n\nPRODUCT REFERENCE IMAGES: Use ${validReferences.map((_, index) => `@Image${index + 1}`).join(', ')} as the visual source of truth for the exact product identity, packaging, color, proportions and visible details. Preserve consistency; do not redesign the product.`;
    }
    const contents = [{ type: 'prompt', text: prompt }];
    for (const [index, url] of validReferences.entries()) {
      contents.push({ type: 'refer_image', url, id: `Image${index + 1}` });
    }
    const payload = {
      contents,
      settings: {
        duration,
        resolution,
        aspect_ratio: aspectRatio,
        audio: body.audio?.voice === 'silent' ? 'native' : 'native'
      }
    };
    const created = await klingRequest(`${KLING_BASE}/omni-video/kling-4.0`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload)
    });
    const taskId = created?.data?.id;
    if (!taskId) return res.status(502).json({ message: 'استجاب Kling دون رقم مهمة يمكن متابعته.' });
    res.status(202).json({ taskId: String(taskId), status: created.data.status || 'submitted', provider: 'Kling 4.0 Official API', duration, resolution, aspectRatio });
  } catch (error) { next(error); }
});

async function downloadProviderVideo(url, taskId) {
  const destination = path.join(videoDir, `${taskId}.mp4`);
  try { await fsp.access(destination); return `/videos/${taskId}.mp4`; } catch {}
  let parsed;
  try { parsed = new URL(url); } catch { return null; }
  if (parsed.protocol !== 'https:' || !(parsed.hostname === 'klingai.com' || parsed.hostname.endsWith('.klingai.com') || parsed.hostname === 'kling.com' || parsed.hostname.endsWith('.kling.com'))) return null;
  const response = await fetch(parsed, { signal: AbortSignal.timeout(180000) });
  if (!response.ok || !response.body) return null;
  const contentLength = Number(response.headers.get('content-length') || 0);
  if (contentLength > 500 * 1024 * 1024) return null;
  const temp = `${destination}.part`;
  try {
    await pipeline(Readable.fromWeb(response.body), fs.createWriteStream(temp));
    const stat = await fsp.stat(temp);
    if (!stat.size || stat.size > 500 * 1024 * 1024) { await fsp.rm(temp, { force: true }); return null; }
    await fsp.rename(temp, destination);
    return `/videos/${taskId}.mp4`;
  } catch {
    await fsp.rm(temp, { force: true }).catch(() => {});
    return null;
  }
}

app.get('/api/video/status/:taskId', requireBarqAccess, async (req, res, next) => {
  try {
    if (!requireKling(res)) return;
    const taskId = String(req.params.taskId || '');
    if (!safeTaskId(taskId)) return res.status(400).json({ message: 'رقم المهمة غير صالح.' });
    const queried = await klingRequest(`${KLING_BASE}/tasks?task_ids=${encodeURIComponent(taskId)}`);
    const task = Array.isArray(queried?.data) ? queried.data[0] : null;
    if (!task) return res.status(404).json({ message: 'لم يتم العثور على مهمة الفيديو.' });
    const video = Array.isArray(task.outputs) ? task.outputs.find((item) => item.type === 'video' && item.url) : null;
    let videoUrl = null;
    if (task.status === 'succeeded' && video?.url) {
      videoUrl = await downloadProviderVideo(video.url, taskId);
      if (!videoUrl) videoUrl = video.url;
    }
    res.json({
      taskId,
      status: task.status,
      message: task.message || '',
      videoUrl,
      providerVideoUrl: task.status === 'succeeded' ? video?.url || null : null,
      duration: video?.duration || queried?.usage?.output_duration || null,
      provider: 'Kling 4.0'
    });
  } catch (error) { next(error); }
});

app.get('/', (_req, res) => res.sendFile(path.join(__dirname, 'index.html')));
app.get('/health', (_req, res) => res.json({ ok: true }));
app.use((err, _req, res, _next) => {
  console.error('[BARQ]', err?.message || err);
  const status = Number(err?.status) || 500;
  res.status(status).json({ message: status >= 500 ? 'حدث خطأ في خادم برق. راجع سجل الخادم وإعدادات المحرك.' : String(err.message || 'طلب غير صالح').slice(0, 700) });
});

app.listen(PORT, () => {
  console.log(`BARQ STUDIO V6 listening at http://localhost:${PORT}`);
  console.log(`Kling key configured: ${Boolean(KLING_API_KEY)}`);
  console.log(`BARQ access password configured: ${Boolean(BARQ_ACCESS_PASSWORD)}`);
});
