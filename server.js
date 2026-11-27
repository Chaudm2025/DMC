"use strict";
/*
 * Xiaozhi YouTube Music MCP — ban chay tren cloud 24/7 (Node.js), v1.3
 * ====================================================================
 * Tu ket noi toi MOT HOAC NHIEU diem cuoi MCP cua Xiaozhi va truc 24/7:
 * khi chatbot yeu cau, server tim bai tren YouTube (Piped API), tra ResourceLink,
 * va cap du lieu am thanh tung trang 100KB qua resources/read
 * (resource://read_from_http) de may chu Xiaozhi phat ra loa ESP32.
 *
 * Bien moi truong:
 *   MCP_ENDPOINTS  nhieu diem cuoi, cach nhau bang dau phay
 *                  VD: wss://api.xiaozhi.me/mcp/?token=AAA,wss://api.xiaozhi.me/mcp/?token=BBB
 *   MCP_ENDPOINT   (cu) mot diem cuoi duy nhat — van duoc ho tro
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
const bufferCache = new Map();
const connStates = new Map(); // endpoint rut gon -> trang thai

function log(...args) { console.log(new Date().toISOString(), ...args); }
function maskUrl(u) { return String(u).replace(/token=[^&]+/i, "token=***"); }
function shortEp(u) { return "ep#" + (ENDPOINTS.indexOf(u) + 1); }

/* ---------------- HTTP health server ---------------- */
http.createServer((req, res) => {
  const states = ENDPOINTS.map(u => ({ endpoint: shortEp(u), state: connStates.get(u) || "?" }));
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, service: "xiaozhi-youtube-mcp-cloud", version: "1.3.0",
                             connections: states, now_playing: nowPlaying,
                             ytdlp_ready: ytdlpReady, cookies_present: cookiesPresent }));
  } else {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Xiaozhi YouTube MCP dang chay. Ket noi: " +
            states.map(s => s.endpoint + "=" + s.state).join(", ") + "\n");
  }
}).listen(PORT, () => log("HTTP health server on port", PORT));

/* ---------------- YouTube qua Piped ---------------- */
async function pipedFetch(path) {
  let lastErr = null;
  for (const base of PIPED_INSTANCES) {
    try {
      const r = await fetch(base + path, { signal: AbortSignal.timeout(8000) });
      if (!r.ok) { lastErr = new Error(base + " HTTP " + r.status); continue; }
      return await r.json();
    } catch (e) { lastErr = e; }
  }
  throw lastErr || new Error("Piped unavailable");
}
async function searchYouTube(query, limit) {
  // Thu tung instance Piped; instance nao tra 0 ket qua thi coi nhu hong, thu tiep.
  let lastErr = null;
  for (const base of PIPED_INSTANCES) {
    try {
      const r = await fetch(base + "/search?q=" + encodeURIComponent(query) + "&filter=music_songs",
                            { signal: AbortSignal.timeout(8000) });
      if (!r.ok) { lastErr = new Error(base + " HTTP " + r.status); continue; }
      const data = await r.json();
      const items = (data.items || []).filter(i => i.url && i.url.includes("watch?v=")).slice(0, limit || 5)
        .map(i => ({ video_id: i.url.split("v=")[1].split("&")[0], title: i.title || "",
                     channel: i.uploaderName || "", watch_url: "https://www.youtube.com" + i.url }));
      if (items.length) return items;
      lastErr = new Error(base + " tra 0 ket qua");
    } catch (e) { lastErr = e; }
  }
  log("Piped search that bai, chuyen sang yt-dlp search:", lastErr && lastErr.message);
  return searchWithYtdlp(query, limit);
}
async function getAudioStream(videoId) {
  const data = await pipedFetch("/streams/" + encodeURIComponent(videoId));
  const streams = (data.audioStreams || []).slice().sort((a, b) => (b.bitrate || 0) - (a.bitrate || 0));
  if (!streams.length) throw new Error("Khong lay duoc am thanh cua video nay");
  const pick = streams.find(s => /audio\/mp4/.test(s.mimeType || "")) || streams[0];
  return { url: pick.url, mimeType: pick.mimeType || "audio/mp4",
           title: data.title || "", channel: data.uploader || "" };
}

/* ---------------- yt-dlp + cookies (vuot tuong bot cua YouTube tren IP cloud) ----------------
 * YouTube chan IP trung tam du lieu (Render) bang loi LOGIN_REQUIRED.
 * Cach vuot chuan: dung yt-dlp kem cookies dang nhap YouTube cua nguoi dung
 * (bien moi truong YOUTUBE_COOKIES chua noi dung file cookies.txt dang Netscape).
 * Link am thanh yt-dlp lay ra gan voi IP cua chinh server nay, va server cung la
 * noi doc du lieu theo trang nen nhat quan.
 */
const YTDLP_PATH = path.join(os.tmpdir(), "yt-dlp");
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
    fs.writeFileSync(COOKIES_PATH, raw.replace(/\n/g, "\n").trim() + "\n");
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
  const url = (await runYtdlp(args)).split("\n").filter(Boolean)[0];
  if (!url) throw new Error("yt-dlp không trả về link âm thanh");
  return { url, mimeType: "audio/mp4", title: "", channel: "" };
}
async function searchWithYtdlp(query, limit) {
  if (!(await ensureYtdlp())) throw new Error("yt-dlp chưa sẵn sàng");
  const out = await runYtdlp(["--no-warnings", "--no-check-certificates", "--flat-playlist", "-J", `ytsearch${limit || 5}:${query}`], 60000);
  const data = JSON.parse(out);
  return (data.entries || []).filter(e => e && e.id).map(e => ({
    video_id: e.id, title: e.title || "", channel: e.channel || e.uploader || "",
    watch_url: "https://www.youtube.com/watch?v=" + e.id }));
}
ensureCookies();
ensureYtdlp(); // tai nen ngay khi khoi dong, khong chan ket noi MCP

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
    const results = await searchYouTube(args.query || "", 1);
    if (!results.length) throw new Error("Không tìm thấy bài hát: " + (args.query || ""));
    const video = results[0];
    let audio = null, ytErr = null, pipedErr = null;
    try { audio = await resolveWithYtdlp(video.video_id); audio.title = video.title; audio.channel = video.channel; }
    catch (e) { ytErr = e; log("yt-dlp resolve loi:", e.message); }
    if (!audio) {
      try { audio = await getAudioStream(video.video_id); }
      catch (e) { pipedErr = e; log("Piped streams loi:", e.message); }
    }
    if (!audio) throw new Error("Không lấy được âm thanh (yt-dlp: " + (ytErr && ytErr.message) + " | piped: " + (pipedErr && pipedErr.message) + ")");
    nowPlaying = { title: audio.title || video.title, channel: audio.channel || video.channel, watch_url: video.watch_url };
    log("▶ Phat:", nowPlaying.title);
    return { content: [
      { type: "text", text: `Đang phát bài hát: ${nowPlaying.title}${nowPlaying.channel ? " — " + nowPlaying.channel : ""}` },
      { type: "resource_link", uri: RESOURCE_URI, name: nowPlaying.title, description: audio.url, mimeType: audio.mimeType }
    ] };
  }
  if (name === "now_playing") {
    return { content: [{ type: "text", text: JSON.stringify({ now_playing: nowPlaying }) }] };
  }
  throw new Error("Unknown tool: " + name);
}

/* ---------------- Doc am thanh theo trang ---------------- */
async function fetchRange(url, start, end) {
  if (bufferCache.has(url)) {
    const buf = bufferCache.get(url);
    if (start >= buf.length) return { done: true };
    return { blob: buf.subarray(start, Math.min(end, buf.length)).toString("base64") };
  }
  const r = await fetch(url, { headers: { Range: `bytes=${start}-${end - 1}` },
                               signal: AbortSignal.timeout(30000), redirect: "follow" });
  if (r.status === 416) return { done: true };
  if (!r.ok) throw new Error("Đọc âm thanh lỗi HTTP " + r.status);
  const buf = Buffer.from(await r.arrayBuffer());
  if (!buf.length) return { done: true };
  if (r.status === 200 && buf.length > end - start) {
    bufferCache.set(url, buf);
    if (bufferCache.size > 3) bufferCache.delete(bufferCache.keys().next().value);
    return { blob: buf.subarray(start, Math.min(end, buf.length)).toString("base64") };
  }
  return { blob: buf.toString("base64") };
}
async function handleResourcesRead(params) {
  const uri = (params && params.uri) || RESOURCE_URI;
  const a = (params && params.arguments) || {};
  const url = String(a.url || "");
  const start = Math.max(0, parseInt(a.start) || 0);
  let end = parseInt(a.end) || 0;
  if (end <= start) end = start + PAGE_SIZE;
  end = Math.min(end, start + PAGE_SIZE);
  if (!url) throw new Error("Thiếu url âm thanh");
  const res = await fetchRange(url, start, end);
  if (res.done) log("Đã gửi xong toàn bộ bài hát ✔");
  return { contents: [{ uri, mimeType: "audio/mpeg", blob: res.done ? DONE_BLOB : res.blob }] };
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
            serverInfo: { name: "XiaoZhiYouTubeMusic-Cloud", version: "1.3.0" },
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
              description: "Đọc dữ liệu âm thanh theo từng trang bằng HTTP Range. arguments: {\"url\": \"địa chỉ âm thanh\", \"start\": 0, \"end\": 102400}; cuối luồng trả về [DONE].",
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
