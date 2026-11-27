"use strict";
/*
 * Xiaozhi YouTube Music MCP — ban chay tren cloud 24/7 (Node.js), v1.4
 * ====================================================================
 * v1.4 chong TIMEOUT: play_song chi tim bai (cac may Piped chay dua song song,
 * thang nhanh nhat thang) roi tra ResourceLink NGAY; viec lay link am thanh
 * bang yt-dlp + tai toan bo bai hat ve bo dem dien ra O NEN. resources/read
 * cho bo dem san sang roi cap tung trang 100KB (resource://read_from_http).
 * Ban v1.3 lam tat ca trong mot luc nen vuot thoi gian cho cua may chu Xiaozhi.
 *
 * Bien moi truong:
 *   MCP_ENDPOINTS  nhieu diem cuoi, cach nhau bang dau phay
 *   MCP_ENDPOINT   (cu) mot diem cuoi duy nhat — van duoc ho tro
 *   YOUTUBE_COOKIES  noi dung file cookies.txt YouTube (de yt-dlp vuot tuong bot)
 *   PORT           cong HTTP health-check (mac dinh 7860; Render tu cap)
 *   PUBLIC_URL     dia chi cong khai cua chinh server (de tu ping giu thuc)
 *   PIPED_INSTANCES  danh sach API Piped tuy chon, cach nhau dau phay
 */
const http = require("http");
const fs = require("fs");
const os = require("os");
const path = require("path");
const { execFile } = require("child_process");
const WebSocket = require("ws");

const PORT = parseInt(process.env.PORT || "7860", 10);
const PUBLIC_URL = process.env.PUBLIC_URL || "";
const RESOURCE_URI = "resource://read_from_http";
const PAGE_SIZE = 100 * 1024;
const DONE_BLOB = Buffer.from("[DONE]", "utf8").toString("base64");
const MAX_AUDIO_BYTES = 40 * 1024 * 1024;

function parseEndpoints() {
  const raw = process.env.MCP_ENDPOINTS || process.env.MCP_ENDPOINT || "";
  return raw.split(/[,\n;]+/).map(s => s.trim()).filter(Boolean);
}
const ENDPOINTS = parseEndpoints();

const PIPED_INSTANCES = (process.env.PIPED_INSTANCES ||
  "https://api.piped.private.coffee,https://pipedapi.ducks.party,https://pipedapi.kavin.rocks," +
  "https://pipedapi.adminforge.de,https://pipedapi.leptons.xyz,https://pipedapi-libre.kavin.rocks")
  .split(",").map(s => s.trim()).filter(Boolean);

let nowPlaying = null;
let lastPlayInfo = null;
const prepCache = new Map(); // watch_url -> trang thai chuan bi am thanh
const connStates = new Map();

function log(...args) { console.log(new Date().toISOString(), ...args); }
function maskUrl(u) { return String(u).replace(/token=[^&]+/i, "token=***"); }
function shortEp(u) { return "ep#" + (ENDPOINTS.indexOf(u) + 1); }
const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ---------------- HTTP health server ---------------- */
http.createServer((req, res) => {
  const states = ENDPOINTS.map(u => ({ endpoint: shortEp(u), state: connStates.get(u) || "?" }));
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, service: "xiaozhi-youtube-mcp-cloud", version: "1.4.0",
                             connections: states, now_playing: nowPlaying, last_play: lastPlayInfo,
                             ytdlp_ready: ytdlpReady, cookies_present: cookiesPresent }));
  } else {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Xiaozhi YouTube MCP dang chay. Ket noi: " +
            states.map(s => s.endpoint + "=" + s.state).join(", ") + "\n");
  }
}).listen(PORT, () => log("HTTP health server on port", PORT));

/* ---------------- Tim kiem: cac instance Piped chay dua song song ---------------- */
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
async function getAudioStreamPiped(videoId) {
  let lastErr = null;
  for (const base of PIPED_INSTANCES) {
    try {
      const r = await fetch(base + "/streams/" + encodeURIComponent(videoId), { signal: AbortSignal.timeout(8000) });
      if (!r.ok) { lastErr = new Error(base + " HTTP " + r.status); continue; }
      const data = await r.json();
      const streams = (data.audioStreams || []).slice().sort((a, b) => (b.bitrate || 0) - (a.bitrate || 0));
      if (!streams.length) { lastErr = new Error(base + " khong co audio stream"); continue; }
      const pick = streams.find(s => /audio\/mp4/.test(s.mimeType || "")) || streams[0];
      return { url: pick.url, mimeType: pick.mimeType || "audio/mp4" };
    } catch (e) { lastErr = e; }
  }
  throw lastErr || new Error("Piped streams unavailable");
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
    execFile(YTDLP_PATH, args, { timeout: timeoutMs || 90000, maxBuffer: 4 * 1024 * 1024 },
      (err, stdout, stderr) => {
        if (err) reject(new Error(((stderr || "").trim().split("\n").slice(-2).join(" ") || err.message).slice(0, 300)));
        else resolve(String(stdout).trim());
      });
  });
}
async function resolveWithYtdlp(videoId) {
  if (!(await ensureYtdlp())) throw new Error("yt-dlp chưa sẵn sàng");
  const args = ["--no-warnings", "--no-check-certificates", "--no-playlist", "-f", "bestaudio[ext=m4a]/bestaudio/best", "--get-url"];
  if (ensureCookies()) args.push("--cookies", COOKIES_PATH);
  args.push("https://www.youtube.com/watch?v=" + videoId);
  const url = (await runYtdlp(args, 30000)).split("\n").filter(Boolean)[0];
  if (!url) throw new Error("yt-dlp không trả về link âm thanh");
  return { url, mimeType: "audio/mp4" };
}
async function searchWithYtdlp(query, limit) {
  if (!(await ensureYtdlp())) throw new Error("yt-dlp chưa sẵn sàng");
  const out = await runYtdlp(["--no-warnings", "--no-check-certificates", "--flat-playlist", "-J", `ytsearch${limit || 5}:${query}`], 25000);
  const data = JSON.parse(out);
  return (data.entries || []).filter(e => e && e.id).map(e => ({
    video_id: e.id, title: e.title || "", channel: e.channel || e.uploader || "",
    watch_url: "https://www.youtube.com/watch?v=" + e.id }));
}
ensureCookies();
ensureYtdlp();

/* ---------------- Chuan bi am thanh o NEN: resolve + tai ve bo dem ---------------- */
function getPrep(watchUrl) { return prepCache.get(watchUrl); }
function startPrepare(video) {
  const key = video.watch_url;
  const old = prepCache.get(key);
  if (old && (old.status === "preparing" || old.status === "ready")) return old;
  const st = { status: "preparing", buf: Buffer.alloc(0), total: 0, done: false,
               error: null, mime: "audio/mp4", title: video.title, startedAt: Date.now() };
  prepCache.set(key, st);
  if (prepCache.size > 2) { // chi giu 2 bai gan nhat
    for (const k of prepCache.keys()) { if (k !== key) { prepCache.delete(k); break; } }
  }
  (async () => {
    try {
      let audio = null;
      try { audio = await resolveWithYtdlp(video.video_id); }
      catch (e) { log("yt-dlp resolve loi:", e.message); }
      if (!audio) {
        try { audio = await getAudioStreamPiped(video.video_id); }
        catch (e) { log("Piped streams loi:", e.message); }
      }
      if (!audio) throw new Error("Không lấy được link âm thanh bằng cả yt-dlp lẫn Piped");
      st.mime = audio.mimeType || "audio/mp4";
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
      st.done = true; st.status = "ready";
      log(`Đã tải xong vào bộ đệm: ${video.title} (${st.total} bytes, ${Date.now() - st.startedAt}ms)`);
    } catch (e) {
      st.error = e.message; st.status = "error"; st.done = true;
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
    startPrepare(video); // chay nen: resolve + tai ve bo dem
    lastPlayInfo = { title: video.title, search_ms: Date.now() - t0, at: new Date().toISOString() };
    log(`▶ play_song: ${video.title} (tìm kiếm ${lastPlayInfo.search_ms}ms, đang chuẩn bị nhạc ở nền)`);
    return { content: [
      { type: "text", text: `Đang phát bài hát: ${video.title}${video.channel ? " — " + video.channel : ""}` },
      { type: "resource_link", uri: RESOURCE_URI, name: video.title, description: video.watch_url, mimeType: "audio/mp4" }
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
  const st = getPrep(url);
  if (!st) throw new Error("Chưa có dữ liệu chuẩn bị cho url này");
  // Cho bo dem co du lieu (toi da ~25s cho trang dau)
  const t0 = Date.now();
  while (Date.now() - t0 < 25000) {
    if (st.error) { log("resources/read: chuẩn bị lỗi, kết thúc luồng:", st.error); return { contents: [{ uri, mimeType: "audio/mpeg", blob: DONE_BLOB }] }; }
    if (st.total > start || st.done) break;
    await sleep(400);
  }
  if (st.error) return { contents: [{ uri, mimeType: "audio/mpeg", blob: DONE_BLOB }] };
  if (st.done && start >= st.total) {
    log("Đã gửi xong toàn bộ bài hát ✔");
    return { contents: [{ uri, mimeType: "audio/mpeg", blob: DONE_BLOB }] };
  }
  if (st.total > start) {
    return { contents: [{ uri, mimeType: "audio/mpeg", blob: st.buf.subarray(start, Math.min(end, st.total)).toString("base64") }] };
  }
  // Chua co du lieu va chua xong: tra trang rong de phia Xiaozhi doc tiep
  return { contents: [{ uri, mimeType: "audio/mpeg", blob: "" }] };
}

/* ---------------- MCP qua WebSocket — moi diem cuoi mot ket noi ---------------- */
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
            serverInfo: { name: "XiaoZhiYouTubeMusic-Cloud", version: "1.4.0" },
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

/* ---------------- Tu ping giu thuc ---------------- */
if (PUBLIC_URL) {
  setInterval(() => { fetch(PUBLIC_URL).catch(() => {}); }, 10 * 60 * 1000);
  log("Keep-alive ping:", PUBLIC_URL, "mỗi 10 phút");
}
