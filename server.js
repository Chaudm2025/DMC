"use strict";
/*
 * Xiaozhi YouTube Music MCP — ban chay tren cloud 24/7 (Node.js), v2.0
 * v2.0: chuan hoa moi nguon nhac sang MP3 bang ffmpeg (npm ffmpeg-static) —
 * dung chuan audio/mpeg cua ban tham chieu Xiaozhi Go; ket qua play_song
 * theo dung khuon ABUGG (text JSON + structuredContent); cong cu
 * play_test_sound phat tieng bip qua AudioContent de kiem tra duong tieng;
 * ghi log MOI method MCP gui den (het diem mu chan doan).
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
// Tieng bip kiem tra 2,5 giay (MP3 64k mono) — nhung san de phat qua AudioContent.
const BEEP_MP3_B64 = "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gAANqxuOWShsFAEAAwYBMzFTSHk0YElV0DDZxqaZCrGhQ8elR7gBRm8JZMW53DyPAAFOJzO01iV876UHLTXvQtmNtVM8Aj0qvpdgYGrHUNW6YqY9APKta7iBi6jSakBJCP/7UsTvgA1BOwcP6KpBTwRh5c/lAGXbG1PEisyKIFB8eVavGaIONpTq4gsyh13zDEyYgBB4CM////y+vG7b/28GxODGGtadqR/////nrn4fh/yqXTNNnS7pbH/gqIREWAz//11MQU1FMy4xMDBVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVV//tSxO6DzAipBg58SIF3heGCv5AAVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVX/+1LE7QAWFOs9ub0AEAAANIOAAARVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVQ==";
const MAX_AUDIO_BYTES = 40 * 1024 * 1024;
const VERSION = "2.0.0";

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
                             last_prep: lastPrep, pot_ready: potReady, ffmpeg_ready: ffmpegReady,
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

/* ---------------- ffmpeg (npm ffmpeg-static): chuan hoa moi nguon thanh MP3 ----------------
 * Ban tham chieu cua Xiaozhi Go (mcp_audio_server) dung audio/mpeg va yeu cau
 * MIME khop du lieu that. Nhac SoundCloud/YouTube la AAC/Opus trong MP4 —
 * chuyen tat ca sang MP3 128k de dung chuan phat cua thiet bi. */
let FFMPEG_PATH = null;
try { FFMPEG_PATH = require("ffmpeg-static"); } catch (e) { FFMPEG_PATH = null; }
let ffmpegReady = false;
function runFfmpeg(args, timeoutMs) {
  return new Promise((resolve, reject) => {
    execFile(FFMPEG_PATH, args, { timeout: timeoutMs || 120000, maxBuffer: 2 * 1024 * 1024 },
      (err, stdout, stderr) => err ? reject(new Error(String(stderr || err.message).slice(-200))) : resolve(stdout));
  });
}
async function probeFfmpeg() {
  if (!FFMPEG_PATH) { log("ffmpeg: không có (bỏ qua chuyển MP3)"); return false; }
  try { await runFfmpeg(["-version"], 15000); ffmpegReady = true; log("ffmpeg sẵn sàng ✔ (mọi nguồn nhạc sẽ chuyển sang MP3)"); return true; }
  catch (e) { log("ffmpeg lỗi khởi động (bỏ qua chuyển MP3):", e.message.slice(0, 120)); return false; }
}
async function transcodeToMp3(inputPath) {
  if (!ffmpegReady) return null;
  const out = inputPath + ".mp3";
  try {
    await runFfmpeg(["-y", "-v", "error", "-i", inputPath, "-codec:a", "libmp3lame", "-b:a", "128k", "-ar", "44100", out], 180000);
    if (fs.existsSync(out) && fs.statSync(out).size > 10000) return out;
  } catch (e) { log("Chuyển MP3 thất bại:", e.message.slice(0, 140)); }
  return null;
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
  await runYtdlp(["--no-warnings", "--no-check-certificates", "--js-runtimes", "node", "-f", "bestaudio/best", "-o", tmpl, e.url], 120000);
  const files = fs.readdirSync(os.tmpdir()).filter(f => f.startsWith(prefix) && !/\.part$|\.ytdl$/.test(f));
  if (!files.length) throw new Error("SoundCloud tai xong nhung khong thay file");
  const filePath = path.join(os.tmpdir(), files[0]);
  return { filePath, mimeType: "audio/mp4", via: "soundcloud" };
}

/* ---------------- Chuan bi am thanh o NEN ---------------- */
function startPrepare(video, query) {
  const key = video.watch_url;
  const old = prepCache.get(key);
  if (old && (old.status === "preparing" || old.status === "ready")) return old;
  const st = { status: "preparing", buf: Buffer.alloc(0), total: 0, done: false,
               error: null, mime: "audio/mpeg", title: video.title, videoId: video.video_id, startedAt: Date.now() };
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
      // Gom moi nguon ve mot FILE roi chuan hoa sang MP3 (chuan phat cua Xiaozhi).
      let srcFile = null;
      if (audio.kind === "file") {
        srcFile = audio.filePath;
      } else {
        log("Đang tải nhạc về file tạm:", video.title);
        const r = await fetch(audio.url, { signal: AbortSignal.timeout(180000), redirect: "follow" });
        if (!r.ok || !r.body) throw new Error("Tải âm thanh lỗi HTTP " + r.status);
        srcFile = path.join(os.tmpdir(), "dl-" + video.video_id + "-" + Date.now() + ".bin");
        const outStream = fs.createWriteStream(srcFile);
        const reader = r.body.getReader();
        let nBytes = 0;
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          nBytes += value.length;
          if (nBytes > MAX_AUDIO_BYTES) { try { await reader.cancel(); } catch (e) {} break; }
          outStream.write(Buffer.from(value));
        }
        await new Promise(res2 => outStream.end(res2));
      }
      let finalFile = srcFile;
      st.mime = audio.mimeType || "audio/mp4";
      const mp3Path = await transcodeToMp3(srcFile);
      if (mp3Path) {
        finalFile = mp3Path;
        st.mime = "audio/mpeg";
        log("Đã chuyển sang MP3:", fs.statSync(mp3Path).size, "bytes");
      }
      st.buf = fs.readFileSync(finalFile);
      st.total = st.buf.length;
      try { fs.unlinkSync(srcFile); } catch (e) {}
      if (finalFile !== srcFile) { try { fs.unlinkSync(finalFile); } catch (e) {} }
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
    inputSchema: { type: "object", properties: {} } },
  { name: "play_test_sound",
    description: "Phát một tiếng bíp kiểm tra ngắn (2,5 giây) ra loa của thiết bị để kiểm tra đường tiếng. Gọi công cụ này khi người dùng nói 'phát tiếng test', 'kiểm tra loa', 'thử tiếng bíp', 'test âm thanh'.",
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
    const audioUrl = audioUrlFor(video);
    const linkName = video.channel ? `${video.title} - ${video.channel}` : video.title;
    return { content: [
      { type: "text", text: JSON.stringify({ playing: true, title: video.title, artist: video.channel || "", source: "youtube", message: `Đang phát: ${linkName}` }) },
      { type: "resource_link", uri: RESOURCE_URI, name: linkName, description: audioUrl, mimeType: "audio/mpeg" }
    ], structuredContent: { playing: true, song: { title: video.title, artist: video.channel || "" },
                            play_url: audioUrl, mime_type: "audio/mpeg", source: "youtube" } };
  }
  if (name === "play_test_sound") {
    log("▶ play_test_sound: phát tiếng bíp kiểm tra (AudioContent trực tiếp)");
    return { content: [
      { type: "text", text: JSON.stringify({ playing: true, title: "Tiếng bíp kiểm tra", message: "Đang phát tiếng bíp kiểm tra loa" }) },
      { type: "audio", data: BEEP_MP3_B64, mimeType: "audio/mpeg" }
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
  const mime = st.mime || "audio/mpeg";
  const t0 = Date.now();
  while (Date.now() - t0 < 60000) {
    if (st.error) { log("resources/read: chuẩn bị lỗi, kết thúc luồng:", st.error); return { contents: [{ uri, mimeType: mime, blob: DONE_BLOB }] }; }
    if (st.total > start || st.done) break;
    await sleep(400);
  }
  if (st.error) return { contents: [{ uri, mimeType: mime, blob: DONE_BLOB }] };
  if (st.done && start >= st.total) {
    log(`resources/read: start=${start} -> [DONE] (tổng ${st.total} bytes)`);
    log("Đã gửi xong toàn bộ bài hát ✔");
    return { contents: [{ uri, mimeType: mime, blob: DONE_BLOB }] };
  }
  if (st.total > start) {
    const n = Math.min(end, st.total) - start;
    log(`resources/read: start=${start} -> ${n} bytes (bộ đệm ${st.total}, done=${st.done})`);
    return { contents: [{ uri, mimeType: mime, blob: st.buf.subarray(start, Math.min(end, st.total)).toString("base64") }] };
  }
  log(`resources/read: start=${start} -> trang rỗng (bộ đệm ${st.total}, done=${st.done})`);
  return { contents: [{ uri, mimeType: mime, blob: "" }] };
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
      if (msg.method) log(`[${tag}] <=`, msg.method, msg.method === "tools/call" ? ((msg.params && msg.params.name) || "") : "", msg.id === undefined ? "(thong bao)" : "");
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
  await probeFfmpeg();
  await setupPot();
  diagnoseCookies();
  const watch = "https://www.youtube.com/watch?v=dQw4w9WgXcQ";
  const baseNoCookies = ["--no-warnings", "--no-check-certificates", "--no-playlist", "--js-runtimes", "node",
                         "-f", "bestaudio[ext=m4a]/bestaudio/best", "--get-url",
                         "--extractor-args", "youtube:player_client=web"];
  try {
    const r = await resolveWithYtdlp("dQw4w9WgXcQ", null, 3);
    log("Kiểm tra A (yt-dlp CÓ cookies, 3 client đầu): OK qua", r.via);
  } catch (e) { log("Kiểm tra A (yt-dlp CÓ cookies, 3 client đầu): LỖI —", e.message.slice(0, 300)); }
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
