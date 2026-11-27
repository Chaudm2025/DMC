"use strict";
/*
 * Xiaozhi YouTube Music MCP — ban chay tren cloud 24/7 (Node.js), v1.6
 * ====================================================================
 * v1.4: play_song tra loi ngay (tim kiem song song), chuan bi nhac o nen.
 * v1.5: khau lay link nhac thu NHIEU chien luoc o nen cho den khi duoc:
 *   1) yt-dlp + cookies voi lan luot cac player_client: web, mac dinh,
 *      android, ios, tv, roi gia lap Chrome (impersonate).
 *   2) Invidious (chay dua nhieu instance).
 *   3) Piped streams (chay dua).
 *   4) SoundCloud qua yt-dlp (phuong an cuoi, khong can cookies).
 * Moi chien luoc loi deu ghi Logs kem ly do. Luc khoi dong server tu kiem
 * tra lay thu link mot bai hat mau va ghi ket qua vao Logs.
 *
 * Bien moi truong:
 *   MCP_ENDPOINTS / MCP_ENDPOINT  diem cuoi MCP cua Xiaozhi
 *   YOUTUBE_COOKIES  noi dung file cookies.txt YouTube
 *   PORT / PUBLIC_URL / PIPED_INSTANCES
 */
const http = require("http");
const fs = require("fs");
const os = require("os");
const path = require("path");
const { execFile, spawn } = require("child_process");
const WebSocket = require("ws");

const PORT = parseInt(process.env.PORT || "7860", 10);
const PUBLIC_URL = process.env.PUBLIC_URL || "";
const RESOURCE_URI = "resource://read_from_http";
const PAGE_SIZE = 100 * 1024;
const DONE_BLOB = Buffer.from("[DONE]", "utf8").toString("base64");
const MAX_AUDIO_BYTES = 40 * 1024 * 1024;
const VERSION = "1.9.0";

function parseEndpoints() {
  const raw = process.env.MCP_ENDPOINTS || process.env.MCP_ENDPOINT || "";
  return raw.split(/[,\n;]+/).map(s => s.trim()).filter(Boolean);
}
const ENDPOINTS = parseEndpoints();

const PIPED_INSTANCES = (process.env.PIPED_INSTANCES ||
  "https://api.piped.private.coffee,https://pipedapi.ducks.party,https://pipedapi.kavin.rocks," +
  "https://pipedapi.adminforge.de,https://pipedapi.leptons.xyz,https://pipedapi-libre.kavin.rocks")
  .split(",").map(s => s.trim()).filter(Boolean);

const INVIDIOUS_INSTANCES = (process.env.INVIDIOUS_INSTANCES ||
  "https://inv.nadeko.net,https://invidious.nerdvpn.de,https://yt.chocolatemoo53.com,https://invidious.f5.si")
  .split(",").map(s => s.trim()).filter(Boolean);

let nowPlaying = null;
let lastPlayInfo = null;
const prepCache = new Map();
const connStates = new Map();

function log(...args) { console.log(new Date().toISOString(), ...args); }
function maskUrl(u) { return String(u).replace(/token=[^&]+/i, "token=***"); }
function shortEp(u) { return "ep#" + (ENDPOINTS.indexOf(u) + 1); }
const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ---------------- HTTP server: health + cong phat nhac /audio/<videoId> ----------------
 * Co 2 gia thuyet ve cach may chu Xiaozhi lay nhac tu ResourceLink:
 * (R) goi resources/read qua MCP voi url = description;
 * (H) tu tai description bang HTTP GET (resource://read_from_http).
 * De ca 2 deu chay: description tro ve /audio/<videoId> cua chinh server nay,
 * va ca HTTP GET lan resources/read deu phuc vu tu cung mot bo dem.
 */
let lastPrep = null;
function audioUrlFor(video) {
  if (PUBLIC_URL) return PUBLIC_URL.replace(/\/+$/, "") + "/audio/" + video.video_id;
  return video.watch_url;
}
function findPrepByVideoId(id) {
  for (const st of prepCache.values()) if (st.videoId === id) return st;
  return null;
}
http.createServer(async (req, res) => {
  const states = ENDPOINTS.map(u => ({ endpoint: shortEp(u), state: connStates.get(u) || "?" }));
  const m = req.url.match(/^\/audio\/([A-Za-z0-9_-]{6,})/);
  if (m) {
   try {
    const st = findPrepByVideoId(m[1]);
    if (!st) { res.writeHead(404, { "Content-Type": "text/plain" }); res.end("chua co bai nay"); return; }
    // Cho du lieu san sang (toi da 60s)
    const t0 = Date.now();
    while (Date.now() - t0 < 60000) {
      if (st.error || st.total > 0 || st.done) break;
      await sleep(400);
    }
    if (st.error) { log("HTTP /audio:", st.title, "-> loi chuan bi:", st.error); res.writeHead(502); res.end("loi chuan bi"); return; }
    const total = st.total;
    const range = req.headers.range || "";
    const rm = range.match(/bytes=(\d+)-(\d*)/);
    let start = 0, end = total - 1, status = 200;
    if (rm) {
      start = parseInt(rm[1]) || 0;
      end = rm[2] ? Math.min(parseInt(rm[2]), total - 1) : total - 1;
      status = 206;
      if (start >= total) {
        if (!st.done) { start = Math.max(0, total - 1); end = total - 1; }
        else { res.writeHead(416, { "Content-Range": `bytes */${total}` }); res.end(); return; }
      }
    }
    const body = st.buf.subarray(start, end + 1);
    log(`HTTP /audio: ${st.title} -> ${status} bytes ${start}-${end}/${total} (done=${st.done}, range="${range || "-"}")`);
    res.writeHead(status, { "Content-Type": st.mime || "audio/mp4", "Content-Length": body.length,
                            "Accept-Ranges": "bytes",
                            ...(status === 206 ? { "Content-Range": `bytes ${start}-${end}/${total}` } : {}) });
    res.end(body);
    return;
   } catch (e) {
    log("HTTP /audio loi xu ly:", e.message);
    try { res.writeHead(500); res.end("loi may chu"); } catch (_) {}
    return;
   }
  }
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, service: "xiaozhi-youtube-mcp-cloud", version: VERSION,
                             connections: states, now_playing: nowPlaying, last_play: lastPlayInfo,
                             last_prep: lastPrep, pot_ready: potReady,
                             ytdlp_ready: ytdlpReady, cookies_present: cookiesPresent }));
  } else {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Xiaozhi YouTube MCP dang chay. Ket noi: " +
            states.map(s => s.endpoint + "=" + s.state).join(", ") + "\n");
  }
}).listen(PORT, () => log("HTTP health server on port", PORT));

/* ---------------- Tim kiem bai hat: cac instance Piped chay dua ---------------- */
async function searchYouTube(query, limit) {
  const attempts = PIPED_INSTANCES.map(base => (async () => {
    const r = await fetch(base + "/search?q=" + encodeURIComponent(query) + "&filter=music_songs",
                          { signal: AbortSignal.timeout(6000) });
    if (!r.ok) throw new Error(base + " HTTP " + r.status);
    const data = await r.json();
    const items = (data.items || []).filter(i => i.url && i.url.includes("watch?v=")).slice(0, limit || 5)
      .map(i => ({ video_id: i.url.split("v=")[1].split("&")[0], title: i.title || "",
                   channel: i.uploaderName || "", watch_url: "https://www.youtube.com" + i.url }));
    if (!items.length) throw new Error(base + " tra 0 ket qua");
    return items;
  })());
  try { return await Promise.any(attempts); }
  catch (e) {
    log("Piped search song song that bai, chuyen sang yt-dlp search");
    return searchWithYtdlp(query, limit);
  }
}

/* ---------------- yt-dlp + cookies ---------------- */
const YTDLP_PATH = process.env.YTDLP_PATH || path.join(os.tmpdir(), "yt-dlp");
const COOKIES_PATH = path.join(os.tmpdir(), "yt-cookies.txt");
let ytdlpReady = false;
let cookiesPresent = false;

async function ensureYtdlp() {
  if (ytdlpReady) return true;
  try {
    if (!fs.existsSync(YTDLP_PATH)) {
      log("Đang tải yt-dlp…");
      const r = await fetch("https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp_linux", { redirect: "follow", signal: AbortSignal.timeout(120000) });
      if (!r.ok) throw new Error("HTTP " + r.status);
      fs.writeFileSync(YTDLP_PATH, Buffer.from(await r.arrayBuffer()));
      fs.chmodSync(YTDLP_PATH, 0o755);
    }
    ytdlpReady = true;
    log("yt-dlp sẵn sàng ✔");
    return true;
  } catch (e) { log("Không tải được yt-dlp:", e.message); return false; }
}
function ensureCookies() {
  const raw = process.env.YOUTUBE_COOKIES || "";
  if (raw.trim()) {
    fs.writeFileSync(COOKIES_PATH, raw.replace(/\\n/g, "\n").trim() + "\n");
    cookiesPresent = true;
    return true;
  }
  cookiesPresent = false;
  return false;
}
function runYtdlp(args, timeoutMs) {
  return new Promise((resolve, reject) => {
    execFile(YTDLP_PATH, args, { timeout: timeoutMs || 90000, maxBuffer: 4 * 1024 * 1024,
                                 env: { ...process.env, PATH: POT_DIR + ":" + (process.env.PATH || "") } },
      (err, stdout, stderr) => {
        if (err) reject(new Error(((stderr || "").trim().split("\n").slice(-2).join(" ") || err.message).slice(0, 300)));
        else resolve(String(stdout).trim());
      });
  });
}
function ytdlpBaseArgs() {
  // --js-runtimes node: yt-dlp doi ban moi can JS runtime de trich xuat YouTube;
  // tren Render khong co Deno nhung co san Node (chinh server nay chay bang Node).
  const args = ["--no-warnings", "--no-check-certificates", "--no-playlist", "--js-runtimes", "node", "-f", "bestaudio[ext=m4a]/bestaudio/best", "--get-url"];
  if (ensureCookies()) args.push("--cookies", COOKIES_PATH);
  // PO token: chi them --plugin-dirs khi provider da dung xong, neu khong yt-dlp se loi.
  if (potReady) args.push("--plugin-dirs", POT_PLUGINS_DIR);
  return args;
}

/* ---------------- PO Token provider (bgutil ban Rust, chay nen cong 4416) ----------------
 * YouTube doi "proof-of-origin token" moi cap dinh dang nhac cho IP datacenter.
 * Provider nay tu sinh token bang BotGuard. Ban Rust co binary chay san:
 * tai 1 file binary + 3 file plugin Python, khong can build.
 * Neu dung khong duoc (mang loi...), he thong van chay nhu ban khong co POT.
 */
const POT_DIR = path.join(os.tmpdir(), "pot");
const POT_BIN = path.join(POT_DIR, "bgutil-pot");
const POT_PLUGINS_DIR = path.join(POT_DIR, "plugins");
const POT_VERSION = "v0.8.1";
let potReady = false;

async function setupPot() {
  if (process.env.POT_DISABLE) { log("PO token: bỏ qua (POT_DISABLE)"); return false; }
  try {
    const extractorDir = path.join(POT_PLUGINS_DIR, "bgutil", "yt_dlp_plugins", "extractor");
    fs.mkdirSync(extractorDir, { recursive: true });
    if (!fs.existsSync(POT_BIN)) {
      log("Đang tải bgutil-pot (PO token provider)…");
      const r = await fetch(`https://github.com/jim60105/bgutil-ytdlp-pot-provider-rs/releases/download/${POT_VERSION}/bgutil-pot-linux-x86_64`,
                            { redirect: "follow", signal: AbortSignal.timeout(180000) });
      if (!r.ok) throw new Error("tải bgutil-pot HTTP " + r.status);
      fs.writeFileSync(POT_BIN, Buffer.from(await r.arrayBuffer()));
      fs.chmodSync(POT_BIN, 0o755);
    }
    for (const f of ["getpot_bgutil.py", "getpot_bgutil_cli.py", "getpot_bgutil_http.py"]) {
      const dest = path.join(extractorDir, f);
      if (!fs.existsSync(dest)) {
        const relPath = `plugin/yt_dlp_plugins/extractor/${f}`;
        const sources = [
          `https://raw.githubusercontent.com/jim60105/bgutil-ytdlp-pot-provider-rs/${POT_VERSION}/${relPath}`,
          `https://cdn.jsdelivr.net/gh/jim60105/bgutil-ytdlp-pot-provider-rs@${POT_VERSION}/${relPath}`
        ];
        let saved = false, lastErr = null;
        for (const src of sources) {
          for (let attempt = 0; attempt < 2 && !saved; attempt++) {
            try {
              const r = await fetch(src, { signal: AbortSignal.timeout(120000) });
              if (!r.ok) throw new Error("HTTP " + r.status);
              fs.writeFileSync(dest, await r.text());
              saved = true;
            } catch (e) { lastErr = e; }
          }
          if (saved) break;
        }
        if (!saved) throw new Error("tải plugin " + f + " thất bại: " + (lastErr && lastErr.message));
      }
    }
    const child = spawn(POT_BIN, ["server", "--host", "127.0.0.1", "--port", "4416"], { stdio: ["ignore", "pipe", "pipe"] });
    child.stderr.on("data", d => log("[pot]", String(d).trim().split("\n").slice(-1)[0].slice(0, 160)));
    child.on("exit", code => { if (potReady) log("[pot] server thoát, mã", code); potReady = false; });
    let up = false;
    for (let i = 0; i < 24 && !up; i++) {
      try { const r = await fetch("http://127.0.0.1:4416/ping", { signal: AbortSignal.timeout(2000) }); up = r.ok; } catch (e) {}
      if (!up) await sleep(500);
    }
    if (!up) throw new Error("POT server không mở cổng 4416");
    potReady = true;
    log("PO token (bgutil) sẵn sàng ✔ — yt-dlp sẽ tự xin token khi lấy nhạc YouTube");
    return true;
  } catch (e) {
    potReady = false;
    log("Không dựng được PO token provider (vẫn chạy không có POT):", e.message);
    return false;
  }
}
/* Thu lan luot nhieu player_client — YouTube hay chan rieng tung client. */
async function resolveWithYtdlp(videoId, stopState, limit) {
  if (!(await ensureYtdlp())) throw new Error("yt-dlp chưa sẵn sàng");
  const watch = "https://www.youtube.com/watch?v=" + videoId;
  // Thu tu uu tien: cac client di dong/Music thuong duoc YouTube cap dinh dang
  // nhac ngay ca khi thieu PO token; client web de cuoi vi hay bi thieu dinh dang.
  const strategies = [
    { label: "client=ios", extra: ["--extractor-args", "youtube:player_client=ios"] },
    { label: "client=android", extra: ["--extractor-args", "youtube:player_client=android"] },
    { label: "client=web_music", extra: ["--extractor-args", "youtube:player_client=web_music"] },
    { label: "client=tv_embedded", extra: ["--extractor-args", "youtube:player_client=tv_embedded"] },
    { label: "client=android_music", extra: ["--extractor-args", "youtube:player_client=android_music"] },
    { label: "client=web", extra: ["--extractor-args", "youtube:player_client=web;formats=missing_pot"] },
    { label: "impersonate-chrome", extra: ["--impersonate", "chrome", "--extractor-args", "youtube:player_client=web"] }
  ];
  const errors = [];
  for (const s of strategies.slice(0, limit || strategies.length)) {
    if (stopState && stopState.won) throw new Error("Đã có nguồn khác thắng, dừng yt-dlp");
    try {
      const out = await runYtdlp([...ytdlpBaseArgs(), ...s.extra, watch], 40000);
      const url = out.split("\n").filter(Boolean)[0];
      if (url) { log("yt-dlp resolve OK bang", s.label); return { url, mimeType: "audio/mp4", via: "yt-dlp " + s.label }; }
      errors.push(s.label + ": khong tra link");
    } catch (e) {
      errors.push(s.label + ": " + e.message.slice(0, 140));
      log("yt-dlp", s.label, "loi:", e.message.slice(0, 140));
    }
  }
  throw new Error(errors.join(" | ").slice(0, 600));
}
async function searchWithYtdlp(query, limit) {
  if (!(await ensureYtdlp())) throw new Error("yt-dlp chưa sẵn sàng");
  const out = await runYtdlp(["--no-warnings", "--no-check-certificates", "--js-runtimes", "node", "--flat-playlist", "-J", `ytsearch${limit || 5}:${query}`], 25000);
  const data = JSON.parse(out);
  return (data.entries || []).filter(e => e && e.id).map(e => ({
    video_id: e.id, title: e.title || "", channel: e.channel || e.uploader || "",
    watch_url: "https://www.youtube.com/watch?v=" + e.id }));
}

/* ---------------- Cac nguon du phong ---------------- */
async function resolveInvidious(videoId) {
  const attempts = INVIDIOUS_INSTANCES.map(base => (async () => {
    const r = await fetch(base + "/api/v1/videos/" + encodeURIComponent(videoId) + "?local=true",
                          { signal: AbortSignal.timeout(8000) });
    if (!r.ok) throw new Error(base + " HTTP " + r.status);
    const d = await r.json();
    const fmts = (d.adaptiveFormats || []).filter(f => /^audio\//.test(f.type || ""))
      .sort((a, b) => (parseInt(b.bitrate) || 0) - (parseInt(a.bitrate) || 0));
    if (!fmts.length) throw new Error(base + " khong co audio");
    return { url: fmts[0].url, mimeType: String(fmts[0].type || "audio/mp4").split(";")[0], via: "invidious " + base };
  })());
  return Promise.any(attempts);
}
async function resolvePipedStreams(videoId) {
  const attempts = PIPED_INSTANCES.map(base => (async () => {
    const r = await fetch(base + "/streams/" + encodeURIComponent(videoId), { signal: AbortSignal.timeout(8000) });
    if (!r.ok) throw new Error(base + " HTTP " + r.status);
    const data = await r.json();
    const streams = (data.audioStreams || []).slice().sort((a, b) => (b.bitrate || 0) - (a.bitrate || 0));
    if (!streams.length) throw new Error(base + " khong co audio stream");
    const pick = streams.find(s => /audio\/mp4/.test(s.mimeType || "")) || streams[0];
    return { url: pick.url, mimeType: pick.mimeType || "audio/mp4", via: "piped " + base };
  })());
  return Promise.any(attempts);
}
/* SoundCloud phat theo manh HLS (m3u8) nen khong tai thang bang fetch duoc;
 * nho yt-dlp tai tron bai thanh file roi doc file vao bo dem. */
async function resolveSoundCloudFile(query, tag, st) {
  if (!(await ensureYtdlp())) throw new Error("yt-dlp chưa sẵn sàng");
  const out = await runYtdlp(["--no-warnings", "--no-check-certificates", "--js-runtimes", "node", "--flat-playlist", "-J", "scsearch1:" + query], 25000);
  const data = JSON.parse(out);
  const e = (data.entries || []).filter(Boolean)[0];
  if (!e || !e.url) throw new Error("SoundCloud khong co ket qua");
  const prefix = "sc-" + String(tag || "x").replace(/[^A-Za-z0-9]/g, "") + "-";
  const tmpl = path.join(os.tmpdir(), prefix + "%(id)s.%(ext)s");
  // Neu co st (bo dem cua bai dang chuan bi): nap dan du lieu vao bo dem trong luc tai,
  // de phia phat khong phai cho tai xong 100% moi co tieng.
  let poller = null;
  if (st) {
    poller = setInterval(() => {
      try {
        const files = fs.readdirSync(os.tmpdir()).filter(f => f.startsWith(prefix) && !/\.ytdl$/.test(f));
        if (!files.length) return;
        let best = null, bestSize = -1;
        for (const f of files) { const s = fs.statSync(path.join(os.tmpdir(), f)).size; if (s > bestSize) { bestSize = s; best = f; } }
        if (!best || bestSize <= st.total) return;
        const fd = fs.openSync(path.join(os.tmpdir(), best), "r");
        const chunk = Buffer.alloc(bestSize - st.total);
        fs.readSync(fd, chunk, 0, chunk.length, st.total);
        fs.closeSync(fd);
        st.buf = Buffer.concat([st.buf, chunk]);
        st.total = st.buf.length;
      } catch (err) {}
    }, 1500);
  }
  try {
    await runYtdlp(["--no-warnings", "--no-check-certificates", "--js-runtimes", "node", "-f", "bestaudio/best", "-o", tmpl, e.url], 120000);
  } finally { if (poller) clearInterval(poller); }
  const files = fs.readdirSync(os.tmpdir()).filter(f => f.startsWith(prefix) && !/\.part$|\.ytdl$/.test(f));
  if (!files.length) throw new Error("SoundCloud tai xong nhung khong thay file");
  const filePath = path.join(os.tmpdir(), files[0]);
  if (st) { // dong bo cuoi: file hoan chinh la chuan nhat
    const full = fs.readFileSync(filePath);
    if (full.length >= st.total) { st.buf = full; st.total = full.length; }
  }
  return { filePath, mimeType: "audio/mp4", via: "soundcloud", progressive: !!st };
}

/* ---------------- Chuan bi am thanh o NEN ---------------- */
function startPrepare(video, query) {
  const key = video.watch_url;
  const old = prepCache.get(key);
  if (old && (old.status === "preparing" || old.status === "ready")) return old;
  const st = { status: "preparing", buf: Buffer.alloc(0), total: 0, done: false,
               error: null, mime: "audio/mp4", title: video.title, videoId: video.video_id, startedAt: Date.now() };
  prepCache.set(key, st);
  prepCache.set(audioUrlFor(video), st);
  lastPrep = { title: video.title, status: "preparing", bytes: 0, via: null };
  if (prepCache.size > 2) {
    for (const k of prepCache.keys()) { if (k !== key) { prepCache.delete(k); break; } }
  }
  (async () => {
    try {
      // Tat ca cac nguon chay DUA dong thoi — nguon nao xong truoc thi dung nguon do.
      const raceState = { won: false };
      const candidates = [
        resolveWithYtdlp(video.video_id, raceState).then(r => ({ ...r, kind: "url" })),
        resolveInvidious(video.video_id).then(r => ({ ...r, kind: "url" })),
        resolvePipedStreams(video.video_id).then(r => ({ ...r, kind: "url" })),
        resolveSoundCloudFile(query || video.title || video.video_id, video.video_id, st).then(r => ({ ...r, kind: "file" }))
      ];
      let audio = null;
      try {
        audio = await Promise.any(candidates);
        raceState.won = true;
        log("Lấy được nhạc qua:", audio.via || "?");
        lastPrep = { title: video.title, status: "downloading", bytes: st.total, via: audio.via || null };
      } catch (agg) {
        const msgs = (agg && agg.errors || []).map(e => (e && e.message || String(e)).slice(0, 160)).join(" || ");
        throw new Error("Tất cả các nguồn đều thất bại — " + msgs.slice(0, 800));
      }
      st.mime = audio.mimeType || "audio/mp4";
      if (audio.kind === "file") {
        if (!(audio.progressive && st.total > 0)) { st.buf = fs.readFileSync(audio.filePath); st.total = st.buf.length; }
        try { fs.unlinkSync(audio.filePath); } catch (e) {}
      } else {
        log("Đang tải nhạc về bộ đệm:", video.title);
        const r = await fetch(audio.url, { signal: AbortSignal.timeout(180000), redirect: "follow" });
        if (!r.ok || !r.body) throw new Error("Tải âm thanh lỗi HTTP " + r.status);
        const reader = r.body.getReader();
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          const b = Buffer.from(value);
          st.buf = Buffer.concat([st.buf, b]);
          st.total = st.buf.length;
          if (st.total > MAX_AUDIO_BYTES) { try { await reader.cancel(); } catch (e) {} break; }
        }
      }
      st.done = true; st.status = "ready";
      lastPrep = { title: video.title, status: "ready", bytes: st.total, via: lastPrep && lastPrep.via };
      log(`Đã tải xong vào bộ đệm: ${video.title} (${st.total} bytes, ${Date.now() - st.startedAt}ms)`);
    } catch (e) {
      st.error = e.message; st.status = "error"; st.done = true;
      lastPrep = { title: video.title, status: "error", bytes: st.total, via: null };
      log("Chuẩn bị âm thanh thất bại:", e.message);
    }
  })();
  return st;
}

/* ---------------- Tools ---------------- */
const TOOLS = [
  { name: "play_song",
    description: "Tìm và PHÁT một bài hát từ YouTube ra loa của thiết bị. Hãy gọi công cụ này ngay khi người dùng yêu cầu nghe/mở/phát nhạc, ví dụ 'Mở bài hát Thấm Thoát trên YouTube', 'Phát bài Despacito'. Tham số là tên bài hát (kèm ca sĩ nếu có), không phải URL. Kết quả trả về gồm một ResourceLink chứa dữ liệu âm thanh để hệ thống phát.",
    inputSchema: { type: "object", properties: { query: { type: "string", description: "Tên bài hát, VD: 'Thấm Thoát'" } }, required: ["query"] } },
  { name: "search_song",
    description: "Tìm kiếm bài hát trên YouTube theo tên bài/ca sĩ, trả về danh sách kết quả gồm tiêu đề và kênh. Dùng khi người dùng muốn tìm bài hoặc chọn bài trước khi phát.",
    inputSchema: { type: "object", properties: { query: { type: "string" }, limit: { type: "integer", default: 5 } }, required: ["query"] } },
  { name: "now_playing",
    description: "Trả về bài hát đang phát qua play_song, nếu có.",
    inputSchema: { type: "object", properties: {} } }
];

async function callTool(name, args) {
  args = args || {};
  if (name === "search_song") {
    const results = await searchYouTube(args.query || "", args.limit || 5);
    return { content: [{ type: "text", text: JSON.stringify({ query: args.query, count: results.length, results }, null, 2) }] };
  }
  if (name === "play_song") {
    const t0 = Date.now();
    const results = await searchYouTube(args.query || "", 1);
    if (!results.length) throw new Error("Không tìm thấy bài hát: " + (args.query || ""));
    const video = results[0];
    nowPlaying = { title: video.title, channel: video.channel, watch_url: video.watch_url };
    startPrepare(video, args.query);
    lastPlayInfo = { title: video.title, search_ms: Date.now() - t0, at: new Date().toISOString() };
    log(`▶ play_song: ${video.title} (tìm kiếm ${lastPlayInfo.search_ms}ms, đang chuẩn bị nhạc ở nền)`);
    return { content: [
      { type: "text", text: `Đang phát bài hát: ${video.title}${video.channel ? " — " + video.channel : ""}` },
      { type: "resource_link", uri: RESOURCE_URI, name: video.title, description: audioUrlFor(video), mimeType: "audio/mp4" }
    ] };
  }
  if (name === "now_playing") {
    return { content: [{ type: "text", text: JSON.stringify({ now_playing: nowPlaying }) }] };
  }
  throw new Error("Unknown tool: " + name);
}

/* ---------------- Doc am thanh theo trang (tu bo dem) ---------------- */
async function handleResourcesRead(params) {
  const uri = (params && params.uri) || RESOURCE_URI;
  const a = (params && params.arguments) || {};
  const url = String(a.url || "");
  const start = Math.max(0, parseInt(a.start) || 0);
  let end = parseInt(a.end) || 0;
  if (end <= start) end = start + PAGE_SIZE;
  end = Math.min(end, start + PAGE_SIZE);
  if (!url) throw new Error("Thiếu url âm thanh");
  const st = prepCache.get(url);
  if (!st) throw new Error("Chưa có dữ liệu chuẩn bị cho url này");
  const t0 = Date.now();
  while (Date.now() - t0 < 60000) {
    if (st.error) { log("resources/read: chuẩn bị lỗi, kết thúc luồng:", st.error); return { contents: [{ uri, mimeType: "audio/mpeg", blob: DONE_BLOB }] }; }
    if (st.total > start || st.done) break;
    await sleep(400);
  }
  if (st.error) return { contents: [{ uri, mimeType: "audio/mpeg", blob: DONE_BLOB }] };
  if (st.done && start >= st.total) {
    log(`resources/read: start=${start} -> [DONE] (tổng ${st.total} bytes)`);
    log("Đã gửi xong toàn bộ bài hát ✔");
    return { contents: [{ uri, mimeType: "audio/mpeg", blob: DONE_BLOB }] };
  }
  if (st.total > start) {
    const n = Math.min(end, st.total) - start;
    log(`resources/read: start=${start} -> ${n} bytes (bộ đệm ${st.total}, done=${st.done})`);
    return { contents: [{ uri, mimeType: "audio/mpeg", blob: st.buf.subarray(start, Math.min(end, st.total)).toString("base64") }] };
  }
  log(`resources/read: start=${start} -> trang rỗng (bộ đệm ${st.total}, done=${st.done})`);
  return { contents: [{ uri, mimeType: "audio/mpeg", blob: "" }] };
}

/* ---------------- MCP qua WebSocket ---------------- */
function connectOne(endpoint) {
  const tag = shortEp(endpoint);
  let delay = 3000;
  function connect() {
    connStates.set(endpoint, "dang ket noi");
    log(`[${tag}] Đang kết nối tới`, maskUrl(endpoint));
    const ws = new WebSocket(endpoint);
    const send = obj => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); };

    ws.on("open", () => { connStates.set(endpoint, "da ket noi"); delay = 3000; log(`[${tag}] Đã kết nối điểm cuối MCP ✔`); });
    ws.on("error", e => log(`[${tag}] Lỗi WebSocket:`, e.message));
    ws.on("close", code => {
      connStates.set(endpoint, "mat ket noi, dang noi lai");
      log(`[${tag}] WebSocket đóng (mã ${code}). Kết nối lại sau ${delay / 1000}s…`);
      setTimeout(connect, delay);
      delay = Math.min(delay * 2, 60000);
    });
    ws.on("message", async raw => {
      let msg;
      try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
      if (!msg.method || msg.id === undefined) return;
      try {
        if (msg.method === "initialize") {
          send({ jsonrpc: "2.0", id: msg.id, result: {
            protocolVersion: (msg.params && msg.params.protocolVersion) || "2024-11-05",
            capabilities: { tools: { listChanged: false }, resources: { subscribe: false, listChanged: false } },
            serverInfo: { name: "XiaoZhiYouTubeMusic-Cloud", version: VERSION },
            instructions: "Đây là MCP phát nhạc YouTube chạy 24/7. Khi người dùng yêu cầu nghe/mở/phát một bài hát, hãy gọi play_song với tên bài hát. play_song trả về ResourceLink chứa âm thanh để hệ thống phát ra loa; đừng đọc URL cho người dùng." } });
          log(`[${tag}] initialize ✔`);
        } else if (msg.method === "ping") {
          send({ jsonrpc: "2.0", id: msg.id, result: {} });
        } else if (msg.method === "tools/list") {
          send({ jsonrpc: "2.0", id: msg.id, result: { tools: TOOLS } });
          log(`[${tag}] tools/list ✔`);
        } else if (msg.method === "tools/call") {
          const name = msg.params && msg.params.name;
          const args = (msg.params && msg.params.arguments) || {};
          log(`[${tag}] tools/call:`, name, JSON.stringify(args));
          const result = await callTool(name, args);
          send({ jsonrpc: "2.0", id: msg.id, result: { ...result, isError: false } });
        } else if (msg.method === "resources/list") {
          send({ jsonrpc: "2.0", id: msg.id, result: { resources: [
            { uri: RESOURCE_URI, name: "Đọc âm thanh từ HTTP",
              description: "Đọc dữ liệu âm thanh theo từng trang. arguments: {\"url\": \"địa chỉ trang xem YouTube của bài hát\", \"start\": 0, \"end\": 102400}; cuối luồng trả về [DONE].",
              mimeType: "audio/mpeg" } ] } });
        } else if (msg.method === "resources/read") {
          const result = await handleResourcesRead(msg.params);
          send({ jsonrpc: "2.0", id: msg.id, result });
        } else {
          send({ jsonrpc: "2.0", id: msg.id, error: { code: -32601, message: "Method not found: " + msg.method } });
        }
      } catch (e) {
        log(`[${tag}] Lỗi xử lý`, msg.method, ":", e.message);
        send({ jsonrpc: "2.0", id: msg.id, result: { content: [{ type: "text", text: "Lỗi: " + e.message }], isError: true } });
      }
    });
  }
  connect();
}

if (!ENDPOINTS.length) {
  log("LỖI: chưa đặt MCP_ENDPOINTS / MCP_ENDPOINT. Hãy đặt trong Environment của dịch vụ trên Render.");
} else {
  log(`Sẽ kết nối ${ENDPOINTS.length} điểm cuối MCP.`);
  ENDPOINTS.forEach(connectOne);
}

/* ---------------- Khoi dong: chan doan cookies + 3 bai kiem tra ----------------
 * A: yt-dlp CO cookies  |  B: yt-dlp KHONG cookies  |  C: tai thang trang xem
 * So sanh A/B/C cho biet loi nam o cookies, o IP may chu, hay o yt-dlp.
 * Chan doan cookies chi ghi TEN cookie (khong ghi gia tri bi mat).
 */
function diagnoseCookies() {
  try {
    if (!fs.existsSync(COOKIES_PATH)) { log("Chẩn đoán cookies: chưa có file cookies"); return; }
    const lines = fs.readFileSync(COOKIES_PATH, "utf8").split("\n").filter(l => l && !l.startsWith("#"));
    const names = new Set();
    let valid = 0;
    for (const l of lines) { const p = l.split("\t"); if (p.length >= 7) { valid++; names.add(p[5]); } }
    const important = ["__Secure-3PSID", "SAPISID", "LOGIN_INFO", "SID", "HSID", "__Secure-1PSID"];
    const found = important.filter(n => names.has(n));
    log(`Chẩn đoán cookies: ${valid} dòng hợp lệ; cookie quan trọng có mặt: ${found.length ? found.join(", ") : "KHÔNG CÓ cookie đăng nhập nào"}`);
  } catch (e) { log("Chẩn đoán cookies lỗi:", e.message); }
}
function buildCookieHeader() {
  try {
    const lines = fs.readFileSync(COOKIES_PATH, "utf8").split("\n").filter(l => l && !l.startsWith("#"));
    const pairs = [];
    for (const l of lines) { const p = l.split("\t"); if (p.length >= 7 && /youtube\.com|google\.com/.test(p[0])) pairs.push(p[5] + "=" + p[6]); }
    return pairs.join("; ");
  } catch (e) { return ""; }
}
ensureCookies();
(async () => {
  if (!(await ensureYtdlp())) return;
  try { log("Phiên bản yt-dlp:", await runYtdlp(["--version"], 10000)); } catch (e) {}
  await setupPot();
  diagnoseCookies();
  const watch = "https://www.youtube.com/watch?v=dQw4w9WgXcQ";
  const baseNoCookies = ["--no-warnings", "--no-check-certificates", "--no-playlist", "--js-runtimes", "node",
                         "-f", "bestaudio[ext=m4a]/bestaudio/best", "--get-url",
                         "--extractor-args", "youtube:player_client=web"];
  try {
    const r = await resolveWithYtdlp("dQw4w9WgXcQ");
    log("Kiểm tra A (yt-dlp CÓ cookies, tất cả client): OK qua", r.via);
  } catch (e) { log("Kiểm tra A (yt-dlp CÓ cookies, tất cả client): LỖI —", e.message.slice(0, 300)); }
  try {
    const r = await resolveWithYtdlp("mev83eSwBcY", null, 3);
    log("Kiểm tra A2 (bài Thấm Thoát trên YouTube): OK qua", r.via);
  } catch (e) { log("Kiểm tra A2 (bài Thấm Thoát trên YouTube): LỖI —", e.message.slice(0, 300)); }
  try {
    const out = await runYtdlp([...baseNoCookies, watch], 60000);
    log("Kiểm tra B (yt-dlp KHÔNG cookies): OK —", out.split("\n")[0].slice(0, 60) + "…");
  } catch (e) { log("Kiểm tra B (yt-dlp KHÔNG cookies): LỖI —", e.message.slice(0, 200)); }
  try {
    const r = await fetch(watch, { headers: { "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
                                              "Cookie": buildCookieHeader(), "Accept-Language": "en-US,en;q=0.9" },
                                   redirect: "follow", signal: AbortSignal.timeout(30000) });
    const html = await r.text();
    log(`Kiểm tra C (tải thẳng trang YouTube): HTTP ${r.status}, ${html.length} ký tự, ` +
        `playerResponse: ${html.includes("ytInitialPlayerResponse") ? "CÓ" : "KHÔNG"}, ` +
        `trang đăng nhập: ${/accounts\.google\.com|ServiceLogin/.test(html) ? "CÓ" : "không"}`);
  } catch (e) { log("Kiểm tra C (tải thẳng trang YouTube): LỖI —", e.message.slice(0, 200)); }
  try {
    const r = await resolveSoundCloudFile("Tham Thoat HuyD Remix", "bootprobe");
    const size = fs.statSync(r.filePath).size;
    try { fs.unlinkSync(r.filePath); } catch (e) {}
    log("Kiểm tra D (SoundCloud, tải trọn bài mẫu): OK —", size, "bytes");
  } catch (e) { log("Kiểm tra D (SoundCloud, tải trọn bài mẫu): LỖI —", e.message.slice(0, 200)); }
})();

/* ---------------- Tu ping giu thuc ---------------- */
if (PUBLIC_URL) {
  setInterval(() => { fetch(PUBLIC_URL).catch(() => {}); }, 10 * 60 * 1000);
  log("Keep-alive ping:", PUBLIC_URL, "mỗi 10 phút");
}
