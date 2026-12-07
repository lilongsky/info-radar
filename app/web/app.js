const $ = selector => document.querySelector(selector);
let tailnetAuth = false;
const desktopQuery = window.matchMedia?.("(min-width: 900px)");
const coarsePointer = window.matchMedia?.("(pointer: coarse)");
const isDesktop = () => desktopQuery?.matches ?? window.innerWidth >= 900;

/* Toast / HUD */
let statusTimer;
function status(text, {persist = false, duration = 3200, actionLabel, onAction, keepOnAction = false} = {}) {
  clearTimeout(statusTimer);
  const node = $("#status");
  node.replaceChildren();
  if (!text) return;
  node.append(element("span", text, "status-text"));
  if (actionLabel && typeof onAction === "function") {
    const action = createButton(actionLabel, "status-action");
    action.addEventListener("click", event => {
      event.stopPropagation();
      // keepOnAction：操作可能被用户取消（例如放弃确认），由操作成功后自行收起提示。
      if (!keepOnAction) status("");
      Promise.resolve(onAction()).catch(error => status(error.message));
    });
    node.append(action);
  }
  if (!persist) {
    statusTimer = setTimeout(() => {
      if (node.querySelector(".status-text")?.textContent === text) status("");
    }, duration);
  }
}
$("#status").addEventListener("click", () => status(""));

/* Theme Management (Auto / Light / Dark) */
const themeStorageKey = "radar-theme";
const themeOrder = ["auto", "light", "dark"];
const darkMedia = window.matchMedia?.("(prefers-color-scheme: dark)");
let currentThemeMode = (() => {
  try {
    const saved = localStorage.getItem(themeStorageKey);
    return themeOrder.includes(saved) ? saved : "auto";
  } catch {
    return "auto";
  }
})();

function applyTheme(mode) {
  const chosen = themeOrder.includes(mode) ? mode : "auto";
  currentThemeMode = chosen;
  if (chosen === "auto") delete document.documentElement.dataset.theme;
  else document.documentElement.dataset.theme = chosen;
  for (const option of document.querySelectorAll("[data-theme-value]")) {
    option.setAttribute("aria-checked", String(option.dataset.themeValue === chosen));
  }
  const isDark = chosen === "dark" || (chosen === "auto" && darkMedia?.matches);
  $("#theme-meta")?.setAttribute("content", isDark ? "#000000" : "#f2f2f7");
  try { localStorage.setItem(themeStorageKey, chosen); } catch {}
}

for (const option of document.querySelectorAll("[data-theme-value]")) {
  option.addEventListener("click", () => applyTheme(option.dataset.themeValue));
}
darkMedia?.addEventListener?.("change", () => {
  if (currentThemeMode === "auto") applyTheme("auto");
});
applyTheme(currentThemeMode);

let handlingUnauthorized = false;
function handleSessionExpired() {
  if (handlingUnauthorized) return;
  handlingUnauthorized = true;
  sessionEpoch += 1;
  closeChannelMenus();
  clearReports();
  stashEditorDraft(); // 保住编辑框里的最新文字，重新登录后可继续编辑
  resetMemoryEditor();
  memoryNotesExpanded = false;
  notesSearchInput.value = "";
  clearSessionViews();
  showLogin();
  status("登录状态已过期，请重新输入访问口令。", {persist: true});
}

async function api(path, method = "GET", body, signal) {
  const options = {method, credentials: "same-origin", cache: "no-store", headers: {}, signal};
  if (method !== "GET") {
    options.headers["X-Radar-Request"] = "1";
  }
  if (body !== undefined) {
    options.headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  tailnetAuth = response.headers.get("X-Radar-Auth") === "tailnet";
  if (!response.ok) {
    let message = "操作失败，请稍后重试。";
    if (response.status === 403 || (response.status === 401 && tailnetAuth)) {
      message = "请从已授权的 Tailscale 设备访问。";
    } else if (response.status === 401) {
      message = "请重新输入访问口令。";
      if (path !== "/api/auth/login" && !$("#content").hidden) {
        handleSessionExpired();
      }
    } else if (response.status === 400) {
      const payload = await response.json().catch(() => null);
      if (typeof payload?.detail === "string" && payload.detail) message = payload.detail;
    }
    const err = new Error(message);
    err.status = response.status;
    throw err;
  }
  handlingUnauthorized = false;
  return response.json();
}

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined && text !== null) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function createButton(text, className) {
  const button = element("button", text, className);
  button.type = "button";
  return button;
}

const SVG_NS = "http://www.w3.org/2000/svg";
function icon(name, className = "icon") {
  if (typeof document.createElementNS !== "function") return element("span", null, className);
  const svg = document.createElementNS(SVG_NS, "svg");
  svg.setAttribute("class", className);
  svg.setAttribute("aria-hidden", "true");
  const use = document.createElementNS(SVG_NS, "use");
  use.setAttribute("href", `#i-${name}`);
  svg.append(use);
  return svg;
}

const sourceLabels = new Map([
  ["bilibili", "B站"], ["coolapk", "酷安"], ["xiaoheihe", "小黑盒"],
  ["wechat_mp", "公众号"], ["wechat_group", "微信"], ["qq_group", "QQ"],
  ["tg_group", "TG"], ["xiaohongshu", "小红书"], ["email", "邮件"], ["manual", "我的投喂"],
]);
const sourceGlyphs = new Map([
  ["bilibili", "B"], ["coolapk", "酷"], ["xiaoheihe", "盒"], ["wechat_mp", "公"], ["wechat_group", "微"],
  ["qq_group", "Q"], ["tg_group", "T"], ["xiaohongshu", "红"], ["email", "@"], ["manual", "投"],
]);
const chatChannelLabels = new Map([
  ["wechat_group", "微信群"], ["qq_group", "QQ 群"], ["tg_group", "TG 群／频道"],
]);
const memoryTypeLabels = new Map([
  ["preferences", "偏好规则"], ["entities", "实体记忆"], ["topics", "主题笔记"], ["feedbacks", "反馈偏好"],
  ["notes", "长期笔记"],
]);
const sourceLabel = source => sourceLabels.get(source) || source || "其他来源";
const numberFormat = new Intl.NumberFormat("zh-CN");
const pad = value => String(value).padStart(2, "0");

function sourceDot(source, className = "src-dot") {
  const dot = element("span", sourceGlyphs.get(source) || (sourceLabel(source) || "·").slice(0, 1), className);
  if (source) dot.dataset.source = source;
  dot.setAttribute("aria-hidden", "true");
  return dot;
}

function formatCompactCount(count) {
  if (!Number.isFinite(count)) return "";
  if (count >= 10000) return `${(count / 10000).toFixed(count >= 100000 ? 0 : 1)}万`;
  return numberFormat.format(count);
}

function formatTimeStamp(iso) {
  const date = new Date(iso || NaN);
  if (Number.isNaN(date.getTime())) return "";
  return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function formatRelativeTime(iso) {
  const date = new Date(iso || NaN);
  if (Number.isNaN(date.getTime())) return "尚未同步";
  const diffMin = Math.max(0, Math.round((Date.now() - date.getTime()) / 60000));
  if (diffMin < 2) return "刚刚更新";
  if (diffMin < 60) return `${diffMin} 分钟前`;
  const diffHour = Math.round(diffMin / 60);
  if (diffHour < 48) return `${diffHour} 小时前`;
  return `${Math.round(diffHour / 24)} 天前`;
}

function formatFeedTime(iso) {
  const date = new Date(iso || NaN);
  if (Number.isNaN(date.getTime())) return "";
  const diffMin = Math.round((Date.now() - date.getTime()) / 60000);
  if (diffMin >= 0 && diffMin < 1) return "刚刚";
  if (diffMin >= 0 && diffMin < 60) return `${diffMin} 分钟前`;
  if (diffMin >= 0 && diffMin < 24 * 60) return `${Math.round(diffMin / 60)} 小时前`;
  return formatTimeStamp(iso);
}

function isHttpUrl(url) {
  return typeof url === "string" && /^https?:\/\//i.test(url);
}

function externalLink(text, url, className) {
  if (!isHttpUrl(url)) return null;
  const link = element("a", text, className);
  link.href = url;
  link.target = "_blank";
  link.rel = "noreferrer";
  return link;
}

function textList(values, className) {
  const list = element("ul", null, className);
  for (const value of values || []) {
    if (value) list.append(element("li", value));
  }
  return list;
}

function durationLabel(seconds) {
  if (!Number.isFinite(seconds) || seconds <= 0) return "";
  const total = Math.floor(seconds);
  return `${pad(Math.floor(total / 60))}:${pad(total % 60)}`;
}

function sourceChannelKey(entry) {
  return JSON.stringify([entry.source || "", entry.channel_id || entry.channel_name || ""]);
}

function getSourceSummary(event) {
  const saved = event.source_summary;
  if (!saved && !Array.isArray(event.sources)) return null;
  const sources = Array.isArray(event.sources)
    ? event.sources.filter(entry => typeof entry?.source === "string" && entry.source)
    : [];
  const platforms = [...new Set(Array.isArray(saved?.platforms)
    ? saved.platforms.filter(source => typeof source === "string" && source)
    : sources.map(entry => entry.source))];
  return {
    platforms,
    platform_count: Number.isInteger(saved?.platform_count) ? saved.platform_count : platforms.length,
    channel_count: Number.isInteger(saved?.channel_count)
      ? saved.channel_count
      : new Set(sources.map(sourceChannelKey)).size,
  };
}

function renderSourceCoverage(event, displayedSource = null) {
  const coverage = document.createDocumentFragment();
  const summary = getSourceSummary(event);
  if (!summary) return coverage;
  if (summary.platform_count > 1) {
    const primary = displayedSource || event.source || summary.platforms[0];
    for (const source of summary.platforms) {
      if (source === primary) continue;
      const badge = element("span", sourceLabel(source), "source-badge secondary-source-badge");
      badge.dataset.source = source;
      coverage.append(badge);
    }
    const sourceCount = Math.max(summary.channel_count, summary.platform_count);
    coverage.append(element(
      "span",
      `跨 ${summary.platform_count} 平台 · ${sourceCount} 来源`,
      "consolidation-badge cross-platform-badge",
    ));
  } else if (summary.channel_count > 1) {
    coverage.append(element(
      "span",
      `同源折叠 ${summary.channel_count} 频道`,
      "consolidation-badge same-source-badge",
    ));
  }
  return coverage;
}

function syncReportTierBadge(badge, event) {
  if (!badge) return;
  const high = event.channel_tier === "high";
  badge.textContent = high ? "★ 高价值群" : event.normal_breakout ? "破格精选" : "普通群";
  badge.dataset.tier = high ? "high" : event.normal_breakout ? "breakout" : "normal";
}

function syncProbeBadge(badge, event) {
  if (!badge) return;
  const verified = event.probe_counts?.web > 0;
  badge.hidden = !event.has_probe;
  badge.textContent = badge.hidden ? "" : verified ? "已联网核实" : "已主动深挖";
  badge.dataset.verified = String(verified);
  badge.title = event.probe_summary || "";
}

function renderMeta(entry, video) {
  const bar = element("div", null, "event-meta");
  const badgeSource = entry.highlighted ? "manual" : entry.source;
  const badgeText = entry.highlighted ? sourceLabel("manual") : (entry.source_label || sourceLabel(entry.source));
  const badge = element("span", badgeText, "source-badge");
  if (badgeSource) badge.dataset.source = badgeSource;
  bar.append(badge, renderSourceCoverage(entry, badgeSource));
  if (entry.story_link?.topic_title) {
    const topic = element("span", `专题 · ${entry.story_link.topic_title}`, "topic-badge");
    topic.title = entry.story_link.topic_title;
    bar.append(topic);
  }
  if (entry.conflict_count > 0) {
    bar.append(element("span", `${entry.conflict_count} 处分歧`, "conflict-badge"));
  } else if (entry.has_comparison) {
    bar.append(element("span", "多方视角", "comparison-badge"));
  }
  if (entry.memory_id || entry.has_probe) {
    const probeBadge = element("span", null, "probe-badge");
    syncProbeBadge(probeBadge, entry);
    bar.append(probeBadge);
  }
  if (entry.channel_tier) {
    const tierBadge = element("span", null, "channel-tier-badge report-tier-badge");
    syncReportTierBadge(tierBadge, entry);
    bar.append(tierBadge);
  }
  if (entry.shared_app) {
    bar.append(element("span", `来自 ${entry.shared_app}`, "shared-app-badge"));
  }
  const emailMeta = entry.email_meta || entry.meta?.email;
  if (emailMeta?.category === "A") {
    const urgent = Boolean(emailMeta.action_required || emailMeta.urgency === "urgent");
    bar.append(element("span", urgent ? "需处理" : "事务邮件", `email-badge ${urgent ? "action" : "notice"}`));
    if (emailMeta.deadline) bar.append(element("span", `截止 ${emailMeta.deadline}`, "email-badge deadline"));
    if (emailMeta.resolved) bar.append(element("span", "已处理", "email-badge resolved"));
  } else if (emailMeta?.category === "B") {
    bar.append(element("span", "订阅资讯", "email-badge newsletter"));
  }
  const bucket = entry.discovery_bucket || entry.extra?.discovery_bucket;
  if (bucket === "serendipity") {
    bar.append(element("span", "破茧探索", "discovery-badge serendipity"));
  } else if (bucket === "follow_core") {
    bar.append(element("span", "核心关注", "discovery-badge core"));
  } else if (bucket === "follow_longtail") {
    bar.append(element("span", "长尾唤醒", "discovery-badge longtail"));
  }
  if (entry.channel_name) bar.append(element("span", entry.channel_name, "meta-text"));
  if (entry.author && entry.author !== entry.channel_name) bar.append(element("span", entry.author, "meta-text"));
  const stamp = formatFeedTime(entry.timestamp);
  if (stamp) {
    const time = element("time", stamp);
    time.dateTime = entry.timestamp;
    time.title = formatTimeStamp(entry.timestamp);
    bar.append(time);
  }
  if (video) {
    const stats = [durationLabel(video.duration)];
    for (const [key, label] of [["view", "播放"], ["like", "赞"]]) {
      const count = video.stat?.[key];
      if (Number.isFinite(count)) stats.push(`${formatCompactCount(count)}${label}`);
    }
    const text = stats.filter(Boolean).join(" · ");
    if (text) bar.append(element("span", text, "video-stats"));
  }
  return bar;
}

function proxyImages(images) {
  return (images || []).filter(image =>
    typeof image?.proxy_url === "string" && /^\/api\/media\/[\w-]+$/.test(image.proxy_url));
}

function mediaUrl(proxyUrl, {width, retry} = {}) {
  const url = new URL(proxyUrl, window.location.origin);
  if (width !== undefined) url.searchParams.set("w", width);
  if (retry !== undefined) url.searchParams.set("retry", retry);
  return `${url.pathname}${url.search}${url.hash}`;
}

/* Lightbox */
const lightbox = $("#image-lightbox");
let lightboxImage = $("#lightbox-image");
const lightboxCaption = $("#lightbox-caption");
let lightboxImages = [];
let lightboxIndex = 0;
let lightboxTrigger;

function showLightboxImage() {
  const image = lightboxImages[lightboxIndex];
  const current = element("img");
  current.id = lightboxImage.id;
  current.alt = image.caption || "图片";
  current.draggable = false;
  current.addEventListener("error", () => {
    if (lightbox.open && lightboxImage === current) {
      current.src = mediaUrl(image.proxy_url, {width: 960});
    }
  }, {once: true});
  lightboxImage.removeAttribute("src");
  lightboxImage.replaceWith(current);
  lightboxImage = current;
  current.src = image.proxy_url;
  lightboxCaption.textContent = image.caption || "";
  lightboxCaption.hidden = !image.caption;
  $("#lightbox-counter").textContent = lightboxImages.length > 1 ? `${lightboxIndex + 1} / ${lightboxImages.length}` : "";
}

function openLightbox(images, index, trigger) {
  lightboxImages = images;
  lightboxIndex = index;
  lightboxTrigger = trigger;
  $("#lightbox-controls").hidden = images.length <= 1;
  showLightboxImage();
  lightbox.showModal();
}

function moveLightbox(offset) {
  const length = lightboxImages.length;
  if (length <= 1) return;
  lightboxIndex = (lightboxIndex + offset + length) % length;
  showLightboxImage();
}

$("#lightbox-close").addEventListener("click", () => lightbox.close());
$("#lightbox-prev").addEventListener("click", () => moveLightbox(-1));
$("#lightbox-next").addEventListener("click", () => moveLightbox(1));
lightbox.addEventListener("click", event => {
  if (event.target === lightbox || event.target.tagName === "FIGURE") lightbox.close();
});
lightbox.addEventListener("keydown", event => {
  if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
  event.preventDefault();
  moveLightbox(event.key === "ArrowLeft" ? -1 : 1);
});
{
  let startX = 0;
  let startY = 0;
  let tracking = false;
  const figure = lightbox.querySelector("figure");
  figure.addEventListener("touchstart", event => {
    if (event.touches.length !== 1) { tracking = false; return; }
    tracking = true;
    startX = event.touches[0].clientX;
    startY = event.touches[0].clientY;
  }, {passive: true});
  figure.addEventListener("touchmove", event => {
    if (!tracking || event.touches.length !== 1) return;
    const dy = event.touches[0].clientY - startY;
    const dx = event.touches[0].clientX - startX;
    if (dy > 0 && Math.abs(dy) > Math.abs(dx)) {
      lightboxImage.style.transform = `translateY(${dy}px) scale(${Math.max(0.85, 1 - dy / 1200)})`;
    }
  }, {passive: true});
  figure.addEventListener("touchend", event => {
    if (!tracking) return;
    tracking = false;
    const touch = event.changedTouches[0];
    const dx = touch.clientX - startX;
    const dy = touch.clientY - startY;
    lightboxImage.style.transform = "";
    if (dy > 110 && Math.abs(dy) > Math.abs(dx)) {
      lightbox.close();
    } else if (Math.abs(dx) > 50 && Math.abs(dx) > Math.abs(dy)) {
      moveLightbox(dx < 0 ? 1 : -1);
    }
  }, {passive: true});
}
lightbox.addEventListener("close", () => {
  if (lightbox.open) return;
  lightboxImages = [];
  lightboxImage.removeAttribute("src");
  lightboxImage.alt = "";
  lightboxImage.style.transform = "";
  lightboxCaption.textContent = "";
  lightboxTrigger?.focus({preventScroll: true});
  lightboxTrigger = undefined;
});

function imageButton(images, index, options = {}) {
  const image = images[index];
  const {width, loading = "lazy", fetchPriority} = options;
  const button = createButton(null, "image-button");
  const label = image.caption ? `放大图片 ${image.caption}` : `放大第 ${index + 1} 张图片`;
  button.setAttribute("aria-label", label);
  const thumbnail = element("img");
  thumbnail.alt = image.caption || "";
  thumbnail.loading = loading;
  if (fetchPriority) thumbnail.fetchPriority = fetchPriority;
  thumbnail.decoding = "async";
  thumbnail.draggable = false;
  if (Number.isInteger(image.width) && image.width > 0 && Number.isInteger(image.height) && image.height > 0) {
    thumbnail.width = image.width;
    thumbnail.height = image.height;
  }
  const retryBadge = element("span", "图片加载失败 · 轻点重试", "image-retry");
  retryBadge.hidden = true;
  button.append(thumbnail, retryBadge);

  let retry = 0;
  let retryTimer;
  let retrying = false;

  function retryThumbnail(attempt) {
    retry = attempt;
    retrying = true;
    thumbnail.src = mediaUrl(image.proxy_url, {width, retry});
  }

  thumbnail.addEventListener("error", () => {
    if (!thumbnail.isConnected || retryTimer !== undefined) return;
    retrying = false;
    if (retry === 0) {
      retryTimer = window.setTimeout(() => {
        retryTimer = undefined;
        if (thumbnail.isConnected) retryThumbnail(1);
      }, 600);
      return;
    }
    button.classList.add("is-broken");
    retryBadge.hidden = false;
    button.setAttribute("aria-label", retryBadge.textContent);
  });
  thumbnail.addEventListener("load", () => {
    window.clearTimeout(retryTimer);
    retryTimer = undefined;
    retrying = false;
    button.classList.remove("is-broken");
    retryBadge.hidden = true;
    button.setAttribute("aria-label", label);
  });
  button.addEventListener("click", event => {
    event.stopPropagation();
    if (retrying || retryTimer !== undefined) return;
    if (button.classList.contains("is-broken")) {
      thumbnail.loading = "eager";
      retryThumbnail(retry >= 5 ? 2 : retry + 1);
      return;
    }
    openLightbox(images, index, button);
  });
  thumbnail.src = mediaUrl(image.proxy_url, {width});
  return button;
}

function renderPreviewMedia(images, video, options) {
  if (!images.length) return null;
  if (video) {
    const index = Math.max(0, images.findIndex(image => image.role === "cover"));
    const cover = images[index];
    const button = imageButton(images, index, {...options, width: 960});
    button.classList.add("video-cover");
    const duration = durationLabel(video.duration);
    if (duration) button.append(element("span", duration, "media-overlay duration"));
    const recognition = [
      (video.cover_ocr || cover.ocr_text) && "封面 OCR",
      (video.cover_vision || cover.vision_text) && "画面解读",
    ].filter(Boolean).join(" · ");
    if (recognition) button.append(element("span", recognition, "media-overlay cover-recognition"));
    return button;
  }
  const grid = element("div", null, "event-images");
  const width = images.length > 1 ? 480 : 960;
  for (const [index] of images.slice(0, 4).entries()) {
    const button = imageButton(images, index, {
      ...options,
      width,
      fetchPriority: index === 0 ? options?.fetchPriority : undefined,
    });
    if (index === 3 && images.length > 4) {
      button.append(element("span", `+${images.length - 4}`, "media-overlay"));
    }
    grid.append(button);
  }
  return grid;
}

/* Reader Sheet (iOS page sheet / macOS centered panel) */
const readerDialog = $("#reader-dialog");
const readerTitle = $("#reader-title");
const readerMeta = $("#reader-meta");
const readerHeaderMeta = $("#reader-header-meta");
const readerTabs = $("#reader-tabs");
const readerTabButtons = [...readerTabs.querySelectorAll("[data-reader-tab]")];
const readerBody = $("#reader-body");
const readerExternalLink = $("#reader-external-link");
const readerScroll = $("#reader-scroll");
const readerHeader = $("#reader-header");
const readerProbeButton = $("#reader-probe");
const readerProbeTime = $("#reader-probe-time");
const readerProbeStatus = $("#reader-probe-status");
const readerProbePanel = $("#reader-probe-panel");
const eventDetailCache = new Map();
const topicDetailCache = new Map();
const eventDetailVersions = new Map();
const topicDetailVersions = new Map();
let detailCacheEpoch = 0;
let detailVersion = 0;
const eventProbeRequests = new Map();
const topicPinRequests = new Map();
const topicDateFormat = new Intl.DateTimeFormat("zh-CN", {year: "numeric", month: "long", day: "numeric"});
let readerTrigger;
let readerRequest;
let readerTopicRequest;
let readerEntry;

function clearDetailCaches() {
  detailCacheEpoch += 1;
  eventDetailCache.clear();
  topicDetailCache.clear();
  eventDetailVersions.clear();
  topicDetailVersions.clear();
}

function invalidateDetail(cache, versions, key) {
  cache.delete(key);
  versions.set(key, ++detailVersion);
}

async function fetchReaderDetail(path, key, signal, cache, versions) {
  if (signal.aborted) return;
  const cached = cache.get(key);
  if (cached) return cached;
  const epoch = detailCacheEpoch;
  const version = ++detailVersion;
  versions.set(key, version);
  const isCurrent = () => !signal.aborted && epoch === detailCacheEpoch && versions.get(key) === version;
  try {
    const detail = await api(path, "GET", undefined, signal);
    // 专题可能按 slug 查询，但编辑器按 memory_id 保存。回包拿到 ID 后也要检查它的版本。
    if (!isCurrent() || (versions.get(detail.memory_id) || 0) > version) return;
    cache.set(key, detail);
    return detail;
  } catch (error) {
    if (isCurrent()) throw error;
  }
}

function fetchEventDetail(id, signal) {
  return fetchReaderDetail(`/api/events/${encodeURIComponent(id)}`, id, signal, eventDetailCache, eventDetailVersions);
}

function splitParagraphs(text) {
  if (!text) return [];
  const raw = text.split(/\n{2,}/).map(chunk => chunk.trim()).filter(Boolean);
  if (raw.length > 1) return raw;
  const lines = text.split(/\n/).map(line => line.trim()).filter(Boolean);
  if (lines.length > 1) return lines;
  const single = raw[0] || "";
  if (single.length <= 240) return single ? [single] : [];
  const sentences = single.match(/[^。！？!?]+[。！？!?]*/g) || [single];
  const chunks = [];
  let buffer = "";
  for (const sentence of sentences) {
    const trimmed = sentence.trim();
    if (!trimmed) continue;
    if (buffer && buffer.length + trimmed.length > 190) {
      chunks.push(buffer);
      buffer = trimmed;
    } else {
      buffer = buffer ? `${buffer} ${trimmed}` : trimmed;
    }
  }
  if (buffer) chunks.push(buffer);
  return chunks;
}

function renderProse(text, skipTitle) {
  let cleaned = (text || "").trim();
  if (skipTitle && cleaned) {
    const firstBreak = cleaned.indexOf("\n");
    const firstLine = (firstBreak === -1 ? cleaned : cleaned.slice(0, firstBreak)).trim();
    if (firstLine === skipTitle.trim()) {
      cleaned = firstBreak === -1 ? "" : cleaned.slice(firstBreak + 1).trim();
    }
  }
  const paragraphs = splitParagraphs(cleaned);
  if (!paragraphs.length) return null;
  const box = element("div", null, "reader-prose");
  for (const paragraph of paragraphs) {
    box.append(element("p", paragraph, "reader-paragraph"));
  }
  return box;
}

const chatGroupSources = new Set(["qq_group", "wechat_group"]);

function isChatItem(item) {
  if (!item?.source) return false;
  if (chatGroupSources.has(item.source)) return true;
  return item.source === "tg_group" && item.extra?.tg_kind !== "channel";
}

function speakerTone(author) {
  let hash = 0;
  for (let index = 0; index < author.length; index += 1) {
    hash = (hash * 31 + author.charCodeAt(index)) >>> 0;
  }
  return String(hash % 6);
}

function splitReplyTarget(rawReply) {
  const trimmed = (rawReply || "").trim();
  if (!trimmed.endsWith("」")) return {replyAuthor: "", replyText: trimmed};
  const idx = trimmed.indexOf("「");
  if (idx >= 1 && idx <= 80) {
    return {
      replyAuthor: trimmed.slice(0, idx).trim(),
      replyText: trimmed.slice(idx + 1, -1).trim(),
    };
  }
  return {replyAuthor: "", replyText: trimmed};
}

function extractInlineReply(text) {
  if (!/^\(回复[ \t]+/.test(text)) return {reply: "", body: text};
  let depth = 0;
  for (let i = 0; i < text.length; i += 1) {
    if (text[i] === "(") depth += 1;
    else if (text[i] === ")") {
      depth -= 1;
      if (depth === 0) {
        const after = text.slice(i + 1);
        if (!after || /^[ \t]+/.test(after)) {
          return {
            reply: text.slice(1, i).replace(/^回复[ \t]+/, "").trim(),
            body: after.trimStart(),
          };
        }
        break;
      }
    }
  }
  const limit = Math.min(text.length, 260);
  for (let i = 4; i < limit; i += 1) {
    if (text[i] === ")") {
      const after = text.slice(i + 1);
      if (!after || /^[ \t]+/.test(after)) {
        return {
          reply: text.slice(1, i).replace(/^回复[ \t]+/, "").trim(),
          body: after.trimStart(),
        };
      }
    }
  }
  return {reply: "", body: text};
}

function parseChatLineHeader(line, {allowBareHeader = false} = {}) {
  const lead = /^[ \t]*\[(\d{1,2}:\d{2})[ \t]+/.exec(line);
  if (!lead) return null;
  const time = lead[1];
  const authorStart = lead[0].length;
  let closeIdx = -1;
  let depth = 1;
  for (let i = authorStart; i < line.length; i += 1) {
    if (line[i] === "[") depth += 1;
    else if (line[i] === "]") {
      depth -= 1;
      if (depth === 0) {
        closeIdx = i;
        break;
      }
    }
  }
  if (closeIdx === -1) {
    const tailRe = allowBareHeader
      ? /^(?:[ \t]*\(回复[ \t]+|[ \t]*[:：]|[ \t]+\S)/
      : /^(?:[ \t]*\(回复[ \t]+|[ \t]*[:：])/;
    for (let i = authorStart; i < line.length; i += 1) {
      if (line[i] === "]" && tailRe.test(line.slice(i + 1))) {
        closeIdx = i;
        break;
      }
    }
  }
  if (closeIdx === -1) return null;
  const author = line.slice(authorStart, closeIdx).trim();
  if (!author) return null;
  const rest = line.slice(closeIdx + 1);

  const headerReply = /^[ \t]*\(回复[ \t]+/.exec(rest);
  if (headerReply) {
    const openIdx = rest.indexOf("(");
    const quoteStart = openIdx + 1;
    let replyEnd = -1;
    let bodyStart = -1;
    const quoteClose = /」\)[ \t]*[:：][ \t]*/.exec(rest.slice(headerReply[0].length));
    if (quoteClose) {
      replyEnd = headerReply[0].length + quoteClose.index + 1;
      bodyStart = headerReply[0].length + quoteClose.index + quoteClose[0].length;
    } else {
      let parenDepth = 0;
      for (let i = openIdx; i < rest.length; i += 1) {
        if (rest[i] === "(") parenDepth += 1;
        else if (rest[i] === ")") {
          parenDepth -= 1;
          if (parenDepth === 0) {
            const colon = /^[ \t]*[:：][ \t]*/.exec(rest.slice(i + 1));
            if (colon) {
              replyEnd = i;
              bodyStart = i + 1 + colon[0].length;
            }
            break;
          }
        }
      }
      if (replyEnd === -1) {
        const fallback = /\)[ \t]*[:：][ \t]*/.exec(rest.slice(headerReply[0].length));
        if (fallback) {
          replyEnd = headerReply[0].length + fallback.index;
          bodyStart = replyEnd + fallback[0].length;
        }
      }
    }
    if (replyEnd !== -1) {
      const rawReply = rest.slice(quoteStart, replyEnd).replace(/^回复[ \t]+/, "").trim();
      const {replyAuthor, replyText} = splitReplyTarget(rawReply);
      return {time, author, replyAuthor, reply: replyText, body: rest.slice(bodyStart)};
    }
  }

  const colonMatch = /^[ \t]*[:：][ \t]*/.exec(rest);
  if (colonMatch) {
    const afterColon = rest.slice(colonMatch[0].length);
    const {reply, body} = extractInlineReply(afterColon);
    const {replyAuthor, replyText} = splitReplyTarget(reply);
    return {time, author, replyAuthor, reply: replyText, body};
  }

  if (allowBareHeader) {
    const bareMatch = /^[ \t]+(\S[\s\S]*)$/.exec(rest);
    if (bareMatch) {
      const {reply, body} = extractInlineReply(bareMatch[1]);
      const {replyAuthor, replyText} = splitReplyTarget(reply);
      return {time, author, replyAuthor, reply: replyText, body};
    }
  }
  return null;
}

function parseChatMessages(text, {allowBareHeader = false, requireMultiple = false} = {}) {
  if (typeof text !== "string" || !text.trim()) return null;
  const lines = text.replace(/\r\n?/g, "\n").split("\n");
  const preamble = [];
  const messages = [];
  for (const line of lines) {
    const parsed = parseChatLineHeader(line, {allowBareHeader});
    if (parsed) {
      messages.push({
        time: parsed.time,
        author: parsed.author,
        replyAuthor: parsed.replyAuthor,
        reply: parsed.reply,
        lines: parsed.body ? [parsed.body] : [],
      });
    } else if (messages.length) {
      messages[messages.length - 1].lines.push(line);
    } else {
      preamble.push(line);
    }
  }
  while (preamble.length && !preamble[0].trim()) preamble.shift();
  while (preamble.length && !preamble[preamble.length - 1].trim()) preamble.pop();
  if (!messages.length) return null;
  if (requireMultiple && (messages.length < 2 || preamble.length > 0)) return null;
  return {preamble, messages};
}

function renderChatMessageBody(lines) {
  const trimmed = [...lines];
  while (trimmed.length && !trimmed[0].trim()) trimmed.shift();
  while (trimmed.length && !trimmed[trimmed.length - 1].trim()) trimmed.pop();
  const forwards = [];
  while (trimmed.length && /^[ \t]*转发自[ \t]+(\S[\s\S]*)$/.test(trimmed[trimmed.length - 1])) {
    forwards.unshift(trimmed.pop().trim());
    while (trimmed.length && !trimmed[trimmed.length - 1].trim()) trimmed.pop();
  }
  const fragment = document.createDocumentFragment();
  let paragraphLines = [];
  let listNode = null;
  let listOrdered = null;

  function flushParagraph() {
    if (!paragraphLines.length) return;
    fragment.append(element("p", paragraphLines.join("\n"), "chat-text"));
    paragraphLines = [];
  }
  function flushList() {
    if (!listNode) return;
    fragment.append(listNode);
    listNode = null;
    listOrdered = null;
  }

  for (const line of trimmed) {
    const stripped = line.trim();
    if (!stripped) {
      flushParagraph();
      flushList();
      continue;
    }
    if (/^https?:\/\/\S+$/i.test(stripped)) {
      const link = probeLink(stripped, stripped, "chat-link");
      if (link) {
        flushParagraph();
        flushList();
        const row = element("p", null, "chat-link-row");
        row.append(link);
        fragment.append(row);
        continue;
      }
    }
    const bulletMatch = /^[ \t]*[-*•·][ \t]+(\S[\s\S]*)$/.exec(line);
    if (bulletMatch) {
      flushParagraph();
      if (!listNode || listOrdered !== false) {
        flushList();
        listNode = element("ul", null, "chat-list");
        listOrdered = false;
      }
      listNode.append(element("li", bulletMatch[1]));
      continue;
    }
    const orderedMatch = /^[ \t]*(\d{1,2})[.、）)][ \t]+(\S[\s\S]*)$/.exec(line);
    if (orderedMatch) {
      flushParagraph();
      if (!listNode || listOrdered !== true) {
        flushList();
        listNode = element("ol", null, "chat-list is-ordered");
        const start = Number(orderedMatch[1]);
        if (start !== 1) listNode.start = start;
        listOrdered = true;
      }
      listNode.append(element("li", orderedMatch[2]));
      continue;
    }
    flushList();
    paragraphLines.push(line.trimEnd());
  }
  flushParagraph();
  flushList();
  for (const forward of forwards) {
    fragment.append(element("p", forward, "chat-forward"));
  }
  return fragment;
}

function renderChatTranscript(text, {compact = false, allowBareHeader = false, requireMultiple = false} = {}) {
  const parsed = parseChatMessages(text, {allowBareHeader, requireMultiple});
  if (!parsed) return null;
  const list = element("ol", null, compact ? "chat-transcript is-compact" : "chat-transcript");
  list.setAttribute("role", "list");
  if (parsed.preamble.length) {
    const preambleItem = element("li", null, "chat-preamble-item");
    preambleItem.append(element("p", parsed.preamble.join("\n"), "chat-preamble"));
    list.append(preambleItem);
  }
  let prevAuthor = "";
  let prevTime = "";
  for (const msg of parsed.messages) {
    const isContinuation = Boolean(prevAuthor && msg.author === prevAuthor && msg.time === prevTime);
    const item = element("li", null, isContinuation ? "chat-message is-continuation" : "chat-message");
    if (!isContinuation) {
      const head = element("div", null, "chat-message-head");
      const speaker = element("span", msg.author, "chat-speaker");
      speaker.dataset.speakerTone = speakerTone(msg.author);
      head.append(speaker, element("time", msg.time, "chat-time"));
      item.append(head);
    }
    const bubble = element("div", null, "chat-bubble");
    if (msg.reply) {
      const quote = element("blockquote", null, "chat-reply");
      quote.append(
        element("span", msg.replyAuthor ? `回复 · ${msg.replyAuthor}` : "回复", "chat-reply-author"),
        element("span", msg.reply, "chat-reply-text"),
      );
      if (msg.reply.length > 72) {
        quote.classList.add("is-expandable");
        quote.tabIndex = 0;
        quote.setAttribute("role", "button");
        quote.setAttribute("aria-expanded", "false");
        const toggle = () => {
          const expanded = quote.classList.toggle("is-expanded");
          quote.setAttribute("aria-expanded", String(expanded));
        };
        quote.addEventListener("click", toggle);
        quote.addEventListener("keydown", event => {
          if (event.key === "Enter" || event.key === " ") {
            event.preventDefault();
            toggle();
          }
        });
      }
      bubble.append(quote);
    }
    bubble.append(renderChatMessageBody(msg.lines));
    if (bubble.childElementCount) item.append(bubble);
    list.append(item);
    prevAuthor = msg.author;
    prevTime = msg.time;
  }
  return list;
}

function detailSection(title, content, className = "") {
  const section = element("section", null, `detail-section ${className}`.trim());
  section.append(element("h4", title), content);
  return section;
}

function renderVideoDetails(extra, cover) {
  const sections = document.createDocumentFragment();
  if (extra.ai_conclusion) {
    sections.append(detailSection("B 站 AI 总结", element("p", extra.ai_conclusion, "full-text"), "highlight-section"));
  }
  const readings = element("dl", null, "cover-reading");
  for (const [label, text] of [
    ["识别文字", extra.cover_ocr || cover?.ocr_text],
    ["画面解读", extra.cover_vision || cover?.vision_text],
  ]) {
    if (text) readings.append(element("dt", label), element("dd", text, "full-text"));
  }
  if (readings.childElementCount) sections.append(detailSection("封面文字与画面解读", readings));

  const comments = element("ul", null, "video-comments");
  for (const comment of extra.hot_comments || []) {
    const likes = Number.isFinite(comment.likes) ? `${numberFormat.format(comment.likes)} 赞` : "";
    const meta = [comment.author, likes].filter(Boolean).join(" · ");
    const entry = element("li");
    if (meta) entry.append(element("span", meta, "comment-meta"));
    entry.append(element("p", comment.text, "full-text"));
    comments.append(entry);
  }
  if (comments.childElementCount) sections.append(detailSection("热门评论", comments));

  const danmaku = textList(extra.danmaku, "danmaku");
  if (danmaku.childElementCount) sections.append(detailSection("弹幕精选", danmaku));
  const tags = textList(extra.tags, "video-tags");
  if (tags.childElementCount) sections.append(detailSection("视频标签", tags));

  if (extra.subtitle_status === "needs_cookie") {
    sections.append(detailSection("视频字幕",
      element("p", "获取 B 站字幕需要登录。请在「采集与设置」中扫码登录并刷新日报。", "full-text")));
  } else if (extra.subtitle_text) {
    const subtitleText = extra.subtitle_text.trim();
    if (subtitleText.length > 280) {
      const container = element("div");
      container.append(element("p", `${subtitleText.slice(0, 120)}…`, "transcript-preview"));
      const fold = element("details", null, "reader-transcript");
      fold.append(element("summary", `展开完整字幕（共 ${numberFormat.format(subtitleText.length)} 字）`));
      const prose = renderProse(subtitleText);
      if (prose) fold.append(prose);
      container.append(fold);
      sections.append(detailSection("视频字幕", container));
    } else {
      sections.append(detailSection("视频字幕", renderProse(subtitleText) || element("p", subtitleText, "full-text")));
    }
  } else {
    sections.append(detailSection("视频字幕", element("p", "暂无可用字幕。", "detail-status")));
  }
  return sections;
}

function renderEventDetail(detail, eventTitle) {
  const content = document.createDocumentFragment();
  const items = detail.items || [];
  if (!items.length) content.append(element("p", "暂无全文。", "detail-status"));
  const itemImages = items.map(item => proxyImages(item.images));
  const gallery = itemImages.flat();
  let imageOffset = 0;

  for (const [index, item] of items.entries()) {
    const section = element("section", null, "detail-item");
    const extra = item.extra || {};
    const video = extra.bvid ? extra : null;
    if (items.length > 1) {
      section.append(renderMeta(item, video));
    }
    const contentStart = section.childElementCount;
    const chatTranscript = renderChatTranscript(item.content, {
      allowBareHeader: false,
      requireMultiple: !isChatItem(item),
    });
    const prose = chatTranscript || renderProse(item.content, index === 0 ? eventTitle : "");
    if (prose) section.append(prose);

    const images = itemImages[index];
    const imageTextLines = new Set();
    if (images.length) {
      const figures = element("div", null, "detail-images");
      for (const [position, image] of images.entries()) {
        const figure = element("figure");
        figure.append(imageButton(gallery, imageOffset + position, {width: 960}));
        const caption = element("figcaption", image.caption);
        if (item.source !== "bilibili" || image.role === "inline") {
          const vision = image.vision_text?.trim();
          const ocr = image.ocr_text?.trim();
          if (vision || ocr) {
            const note = element("details", null, "detail-image-note");
            note.append(element("summary", vision ? "配图解读" : "图内文字"));
            for (const [label, text] of [["画面解读", vision], ["图内文字", ocr === vision ? "" : ocr]]) {
              if (!text) continue;
              note.append(element("p", `${label}：${text}`));
              for (const line of text.split("\n")) imageTextLines.add(line.trim());
            }
            caption.append(note);
          }
        }
        if (image.caption || caption.childElementCount) figure.append(caption);
        figures.append(figure);
      }
      section.append(figures);
      imageOffset += images.length;
    }

    if (video) {
      const cover = images.find(image => image.role === "cover") || images[0];
      section.append(renderVideoDetails(extra, cover));
    } else if (item.ocr_text && item.ocr_text !== item.content) {
      const ocr = item.ocr_text.split("\n").filter(line => !imageTextLines.has(line.trim())).join("\n").trim();
      if (ocr) section.append(detailSection("图片文字", renderProse(ocr) || element("p", ocr, "full-text")));
    }
    if (section.childElementCount === contentStart) {
      const message = item.source === "email"
        ? "此邮件无纯文本正文（可能仅含未缓存图片），请前往原邮件客户端查看完整内容。"
        : "暂无全文。";
      section.append(element("p", message, "detail-status"));
    }
    content.append(section);
  }
  return content;
}

const readerList = value => Array.isArray(value) ? value : [];

function readerSourceBadge(source) {
  const badge = element("span", sourceLabel(source), "source-badge");
  badge.dataset.source = source;
  return badge;
}

function analysisGroup(title, sections) {
  const section = element("section", null, "analysis-group");
  section.append(element("h3", title));
  for (const [heading, content] of sections) {
    if (content.childElementCount) section.append(heading ? detailSection(heading, content) : content);
  }
  return section.childElementCount > 1 ? section : null;
}

function renderVerification(verification) {
  const consensus = textList(readerList(verification.consensus).filter(text => typeof text === "string"), "analysis-list");
  const singles = element("ul", null, "analysis-list");
  for (const entry of readerList(verification.single_source)) {
    if (!entry?.claim) continue;
    const row = element("li", entry.claim);
    if (entry.source) row.append(element("span", entry.source, "analysis-tag single-source-tag"));
    singles.append(row);
  }

  const conflicts = element("div", null, "analysis-cards");
  for (const conflict of readerList(verification.conflicts)) {
    if (!conflict?.point) continue;
    const card = element("div", null, "analysis-card conflict-card");
    card.append(element("h5", conflict.point));
    const positions = element("ul", null, "conflict-positions");
    positions.setAttribute("role", "list");
    for (const position of readerList(conflict.positions)) {
      if (!position?.source || !position.stance) continue;
      const row = element("li");
      row.append(element("span", position.source, "analysis-tag"), element("p", position.stance));
      positions.append(row);
    }
    if (positions.childElementCount) card.append(positions);
    conflicts.append(card);
  }
  return analysisGroup("事实交叉核验", [["多源共识", consensus], ["单源待核实", singles], ["信源分歧", conflicts]]);
}

function renderComparison(comparison) {
  const stances = element("div", null, "analysis-cards");
  for (const stance of readerList(comparison.stances)) {
    if (!stance?.label || !stance.summary) continue;
    const card = element("div", null, "analysis-card");
    const sources = element("div", null, "analysis-meta");
    for (const source of readerList(stance.sources)) {
      if (source) sources.append(element("span", source, "analysis-tag"));
    }
    card.append(element("h5", stance.label), element("p", stance.summary));
    if (sources.childElementCount) card.append(sources);
    stances.append(card);
  }
  const platforms = element("div", null, "analysis-cards");
  for (const view of readerList(comparison.platform_diffs)) {
    if (!view?.platform || !view.focus) continue;
    const card = element("div", null, "analysis-card");
    const header = element("div", null, "analysis-meta");
    header.append(element("h5", sourceLabel(view.platform)));
    if (view.tone) header.append(element("span", view.tone, "analysis-tag tone-tag"));
    card.append(header, element("p", view.focus));
    platforms.append(card);
  }
  return analysisGroup("各方表述对比", [["观点阵营", stances], ["平台温差", platforms]]);
}

function renderPerspectives(detail) {
  const cards = element("div", null, "analysis-cards");
  const profiles = readerList(detail.source_profiles);
  const sources = readerList(detail.sources);
  for (const view of readerList(detail.perspectives)) {
    if (!view) continue;
    const card = element("article", null, "analysis-card");
    const header = element("div", null, "analysis-meta");
    const channelId = view.channel_id || sources.find(source => source?.source === view.source
      && view.channel_name && source.channel_name === view.channel_name)?.channel_id;
    const profile = profiles.find(profile => profile.source === view.source && (channelId
      ? profile.channel_id === channelId
      : view.channel_name && profile.channel_name === view.channel_name));
    if (view.source) header.append(readerSourceBadge(view.source));
    if (view.channel_name) header.append(element("span", view.channel_name));
    if (profile?.role) header.append(element("span", profile.role, "analysis-tag role-tag"));
    if (header.childElementCount) card.append(header);
    if (view.title) card.append(element("h4", view.title));
    if (view.summary) card.append(element("p", view.summary));
    const points = textList(readerList(view.key_points).filter(text => typeof text === "string"), "key-points");
    if (points.childElementCount) card.append(points);
    const link = externalLink("原文 ↗", view.url, "original-link");
    if (link) card.append(link);
    if (card.childElementCount) cards.append(card);
  }
  return analysisGroup("各来源视角快照", [[null, cards]]);
}

const probeFindingLabels = new Map([
  ["local_chat", "群聊打捞"], ["local_archive", "存量档案"],
  ["web_brave", "Brave 检索"], ["web_tavily", "Tavily 核验"],
]);
const probeProviderLabels = new Map([["brave", "Brave"], ["tavily", "Tavily"]]);

function safeHref(url) {
  if (!isHttpUrl(url)) return null;
  try {
    return new URL(url).href;
  } catch {
    return null;
  }
}

function probeLink(text, url, className) {
  const link = externalLink(text, safeHref(url), className);
  if (link) link.rel = "noopener noreferrer";
  return link;
}

function renderProbePanel(probe) {
  if (!probe) return null;
  const panel = element("section", null, "probe-panel");
  const header = element("header", null, "probe-header");
  const meta = element("div", null, "probe-meta");
  meta.append(element("span", probe.trigger === "auto" ? "自动深挖" : "手动深挖", "analysis-tag probe-trigger"));
  const stamp = formatTimeStamp(probe.probed_at);
  if (stamp) {
    const time = element("time", stamp);
    time.dateTime = probe.probed_at;
    meta.append(time);
  }
  header.append(element("h3", "主动深挖补充"), meta);
  panel.append(header);
  if (probe.summary) panel.append(element("p", probe.summary, "probe-summary"));

  const findings = element("ul", null, "probe-list");
  for (const finding of readerList(probe.findings)) {
    if (!finding?.claim) continue;
    const row = element("li", null, "probe-card");
    const labels = element("div", null, "probe-meta");
    const kind = probeFindingLabels.get(finding.kind);
    if (kind) labels.append(element("span", kind, "analysis-tag"));
    const source = finding.source && sourceLabel(finding.source);
    const link = probeLink(`${source || "查看来源"} ↗`, finding.url, "probe-finding-link");
    if (link) labels.append(link);
    else if (source) labels.append(element("span", source));
    if (labels.childElementCount) row.append(labels);
    row.append(element("p", finding.claim));
    findings.append(row);
  }

  const highlights = element("ul", null, "probe-list");
  for (const chat of readerList(probe.chat_highlights)) {
    if (!chat?.snippet) continue;
    const row = element("li", null, "probe-card");
    const channel = element("div", null, "probe-meta");
    if (chat.channel_name) channel.append(element("strong", chat.channel_name));
    if (chat.channel_tier === "high") {
      const tier = element("span", "★", "analysis-tag probe-high-tier");
      tier.setAttribute("role", "img");
      tier.setAttribute("aria-label", "高价值群");
      channel.append(tier);
    }
    if (chat.source) channel.append(element("span", chatChannelLabels.get(chat.source) || sourceLabel(chat.source)));
    if (channel.childElementCount) row.append(channel);
    const transcript = renderChatTranscript(chat.snippet, {compact: true, allowBareHeader: true});
    row.append(transcript || element("p", chat.snippet, "probe-chat-plain"));
    highlights.append(row);
  }

  const sources = element("ul", null, "probe-list");
  for (const source of readerList(probe.web_sources)) {
    const link = probeLink(null, source?.url, "probe-card probe-web-link");
    if (!link) continue;
    const title = typeof source.title === "string" ? source.title.trim() : "";
    const labels = element("span", null, "probe-meta");
    const provider = probeProviderLabels.get(source.provider);
    if (provider) labels.append(element("span", provider, "analysis-tag"));
    labels.append(element("span", title || new URL(link.href).hostname || link.href, "probe-web-title"));
    link.append(labels);
    if (source.snippet) link.append(element("span", source.snippet));
    const row = element("li");
    row.append(link);
    sources.append(row);
  }

  for (const [title, list] of [["补充发现", findings], ["群聊摘录", highlights], ["网页来源", sources]]) {
    if (!list.childElementCount) continue;
    list.setAttribute("role", "list");
    panel.append(detailSection(title, list));
  }
  return panel;
}

function renderReaderAnalysis(detail, probe) {
  const content = document.createDocumentFragment();
  for (const section of [detail.verification && renderVerification(detail.verification),
    detail.comparison && renderComparison(detail.comparison), renderPerspectives(detail), renderProbePanel(probe)]) {
    if (section) content.append(section);
  }
  if (!content.childElementCount) content.append(element("p", "暂无多源研判。", "detail-status"));
  return content;
}

const storyTopicKey = story => story?.topic_id || story?.topic_slug;

async function fetchTopicDetail(key, signal) {
  const pending = topicPinRequests.get(key);
  if (pending) await pending.catch(() => {});
  return fetchReaderDetail(`/api/topics/${encodeURIComponent(key)}`, key, signal, topicDetailCache, topicDetailVersions);
}

function invalidateTopicDetail(id) {
  invalidateDetail(topicDetailCache, topicDetailVersions, id);
  for (const [key, topic] of topicDetailCache) {
    if (topic.memory_id === id) invalidateDetail(topicDetailCache, topicDetailVersions, key);
  }
}

function renderTopicHeader(topic, topicKey) {
  const header = element("header", null, "topic-header");
  header.append(element("h3", topic.title));
  if (topic.description) header.append(element("p", topic.description));
  const actions = element("div", null, "topic-actions");
  const pin = createButton("重点追踪", "btn-gray topic-pin");
  pin.prepend(icon("star"));
  pin.setAttribute("aria-pressed", String(Boolean(topic.pinned)));
  const pinStatus = element("p", null, "topic-pin-status");
  pinStatus.setAttribute("role", "status");
  pin.addEventListener("click", async () => {
    const topicId = topic.memory_id || topicKey;
    if (topicPinRequests.has(topicId)) return;
    const keys = new Set([topicId, topicKey, topic.slug].filter(Boolean));
    pin.setAttribute("aria-disabled", "true");
    pinStatus.textContent = "";
    const request = api(`/api/topics/${encodeURIComponent(topicId)}/pin`, "PUT", {pinned: !topic.pinned});
    for (const key of keys) {
      invalidateDetail(topicDetailCache, topicDetailVersions, key);
      topicPinRequests.set(key, request);
    }
    try {
      const result = await request;
      topic.pinned = result.pinned;
      pin.setAttribute("aria-pressed", String(topic.pinned));
    } catch (error) {
      pinStatus.textContent = error.message;
    } finally {
      for (const key of keys) topicPinRequests.delete(key);
      pin.removeAttribute("aria-disabled");
    }
  });

  const edit = createButton("在记忆中编辑", "btn-tinted");
  edit.addEventListener("click", () => {
    readerDialog.close();
    const note = {memory_id: topic.memory_id, type: "topics", title: topic.title, description: topic.description};
    show("memory", {note}).catch(error => status(error.message));
  });
  actions.append(pin, edit);
  header.append(actions, pinStatus);
  return header;
}

function renderTopicTimeline(topic, story, eventId) {
  const content = document.createDocumentFragment();
  content.append(renderTopicHeader(topic, storyTopicKey(story)));
  const current = element("dl", null, "topic-current");
  for (const [label, text] of [["前情提要", story.prev_context], ["今日增量", story.delta], ["风向变化", story.shift]]) {
    if (typeof text !== "string" || !text.trim()) continue;
    const row = element("div");
    row.append(element("dt", label), element("dd", text));
    current.append(row);
  }
  if (current.childElementCount) content.append(current);

  const timeline = element("ol", null, "topic-timeline");
  timeline.setAttribute("role", "list");
  for (const episode of readerList(topic.events)) {
    if (!episode?.memory_id) continue;
    const row = element("li", null, "topic-episode");
    const date = new Date(episode.created_at || NaN);
    if (!Number.isNaN(date.getTime())) {
      const stamp = element("time", topicDateFormat.format(date));
      stamp.dateTime = episode.created_at;
      row.append(stamp);
    }
    const heading = element("h4");
    if (episode.memory_id === eventId) {
      row.setAttribute("aria-current", "true");
      heading.append(element("span", episode.title), element("span", "当前", "analysis-tag"));
    } else {
      const open = createButton(episode.title, "topic-episode-title");
      open.addEventListener("click", () => openReader(reportEvent({...episode, timestamp: episode.created_at}), open));
      heading.append(open);
    }
    row.append(heading);
    const storyLink = episode.story_link;
    const episodeTopicKey = storyTopicKey(storyLink);
    const sameTopic = episodeTopicKey && (episodeTopicKey === topic.memory_id || episodeTopicKey === topic.slug);
    const summary = (sameTopic && storyLink.delta) || episode.summary;
    if (summary) row.append(element("p", summary));
    const sources = element("div", null, "analysis-meta");
    const platforms = new Set(readerList(episode.sources).map(source => source?.source).filter(Boolean));
    for (const source of platforms) sources.append(readerSourceBadge(source));
    if (sources.childElementCount) row.append(sources);
    timeline.append(row);
  }
  content.append(timeline.childElementCount ? timeline : element("p", "暂无关联事件。", "detail-status"));

  const prose = renderProse(topic.text);
  if (prose) {
    const wiki = element("details", null, "topic-wiki");
    wiki.append(element("summary", "专题 Wiki"), prose);
    content.append(wiki);
  }
  return content;
}

function refreshReaderStory(entry) {
  if (entry.reports === latestReports) return;
  entry.reports = latestReports;
  for (const report of latestReports) {
    const current = report.content?.events?.find(event => event.memory_id === entry.event.memory_id);
    if (!current) continue;
    const {story_link} = current;
    entry.event = {...entry.event, story_link};
    entry.detail = {...entry.detail, story_link};
    readerMeta.replaceChildren(renderMeta(entry.event, entry.event.video_meta));
    break;
  }
}

function hideReaderTimeline() {
  const timelineTab = $("#reader-tab-timeline");
  const moveFocus = document.activeElement === timelineTab;
  timelineTab.hidden = true;
  selectReaderTab("raw");
  if ($("#reader-tab-analysis").hidden) resetReaderTabs();
  if (moveFocus) {
    const fallback = readerTabs.hidden ? $("#reader-close") : $("#reader-tab-raw");
    fallback.focus({preventScroll: true});
  }
}

async function loadReaderTimeline(entry) {
  const request = new AbortController();
  readerTopicRequest = request;
  const isCurrent = () => !request.signal.aborted && readerTopicRequest === request && readerDialog.open;
  const loading = element("p", "正在加载专题时间线…", "detail-status");
  loading.setAttribute("role", "status");
  readerBody.replaceChildren(loading);
  try {
    while (isCurrent()) {
      // 日报在请求发出时清缓存，等新数据生效后再确定专题关联。
      if (pendingReportReload) {
        await pendingReportReload.promise;
        continue;
      }
      refreshReaderStory(entry);
      const story = entry.detail.story_link;
      const key = storyTopicKey(story);
      if (!key) {
        hideReaderTimeline();
        return;
      }
      const epoch = detailCacheEpoch;
      await fetchTopicDetail(key, request.signal);
      if (!isCurrent()) return;
      // 在绘制前检查缓存，等待期间失效时重新读取。
      const topic = epoch === detailCacheEpoch && topicDetailCache.get(key);
      if (!topic) continue;
      readerBody.replaceChildren(renderTopicTimeline(topic, story, entry.event.memory_id));
      return;
    }
  } catch (error) {
    if (!isCurrent()) return;
    loading.textContent = error.status === 404 ? "暂时找不到这个专题。" : error.message;
    const retry = createButton("重试", "btn-tinted reader-retry");
    retry.addEventListener("click", () => {
      loadReaderTimeline(entry);
      readerBody.focus({preventScroll: true});
    });
    readerBody.replaceChildren(loading, retry);
  } finally {
    if (readerTopicRequest === request) readerTopicRequest = undefined;
  }
}

function resetReaderTabs() {
  readerTopicRequest?.abort();
  readerTopicRequest = undefined;
  readerTabs.hidden = true;
  for (const attribute of ["role", "aria-labelledby", "tabindex"]) readerBody.removeAttribute(attribute);
}

function selectReaderTab(tab) {
  const selected = readerTabButtons.find(button => button.dataset.readerTab === tab && !button.hidden);
  if (!readerEntry?.detail || !selected) return;
  readerTopicRequest?.abort();
  readerTopicRequest = undefined;
  for (const button of readerTabButtons) {
    button.setAttribute("aria-selected", String(button === selected));
    button.tabIndex = button === selected ? 0 : -1;
  }
  const {event, detail} = readerEntry;
  readerBody.setAttribute("aria-labelledby", selected.id);
  if (tab === "analysis") readerBody.replaceChildren(renderReaderAnalysis(detail, detail.probe ?? event.probe));
  else if (tab === "timeline") loadReaderTimeline(readerEntry);
  else readerBody.replaceChildren(renderEventDetail(detail, event.title));
}

function hasReaderAnalysis(event, detail, probe) {
  if (!detail) return false;
  if (detail.verification || detail.comparison || detail.perspectives?.length > 1) return true;
  return Boolean(probe) && [detail, event].some(entry => {
    const summary = getSourceSummary(entry);
    return summary?.channel_count > 1 || summary?.platform_count > 1;
  });
}

function reportProbeFields(probe) {
  return {has_probe: Boolean(probe), probe_counts: probe?.counts ?? {}, probe_summary: probe?.summary ?? ""};
}

function renderReaderEntry(entry, previousStory) {
  const {event, detail} = entry;
  if (detail?.probe === null) event.probe = null;
  const probe = detail?.probe ?? event.probe;
  if (probe || probe === null) {
    Object.assign(event, reportProbeFields(probe));
    syncProbeBadge(readerMeta.querySelector(".probe-badge"), event);
  }
  syncReaderProbeButton();

  const hasAnalysis = hasReaderAnalysis(event, detail, probe);
  const panel = hasAnalysis ? null : renderProbePanel(probe);
  readerProbePanel.replaceChildren(...(panel ? [panel] : []));
  readerProbePanel.hidden = !panel;
  if (!detail) return;

  const hasTimeline = Boolean(storyTopicKey(detail.story_link));
  if (!hasAnalysis && !hasTimeline) {
    resetReaderTabs();
    readerBody.replaceChildren(renderEventDetail(detail, event.title));
    return;
  }

  const selected = readerTabs.hidden ? null : readerTabButtons.find(button => button.getAttribute("aria-selected") === "true");
  for (const button of readerTabButtons) {
    const tab = button.dataset.readerTab;
    button.hidden = (tab === "analysis" && !hasAnalysis) || (tab === "timeline" && !hasTimeline);
  }
  readerBody.setAttribute("role", "tabpanel");
  readerBody.tabIndex = 0;
  readerTabs.hidden = false;
  if (selected && !selected.hidden) {
    const tab = selected.dataset.readerTab;
    if (tab !== "timeline" || storyTopicKey(previousStory) !== storyTopicKey(detail.story_link)) selectReaderTab(tab);
  } else {
    selectReaderTab(hasAnalysis ? "analysis" : "timeline");
  }
}

function canProbeReader(entry) {
  if (!entry?.event.memory_id || entry.event._isUndercurrent || entry.event.has_full_content === false) return false;
  const {event, detail} = entry;
  return Object.hasOwn(event, "has_probe") || Object.hasOwn(event, "probe")
    || (detail != null && Object.hasOwn(detail, "probe"));
}

function syncReaderProbeButton() {
  const eventId = readerEntry?.event.memory_id;
  const pending = eventProbeRequests.has(eventId);
  const probe = readerEntry?.detail?.probe ?? readerEntry?.event?.probe;
  const hasProbe = Boolean(probe || readerEntry?.event?.has_probe);
  readerProbeButton.hidden = !canProbeReader(readerEntry);
  readerProbeButton.disabled = pending;
  readerProbeButton.textContent = pending ? "正在深挖…" : (hasProbe ? "重新深挖" : "深挖此话题");
  if (pending) readerProbeButton.setAttribute("aria-busy", "true");
  else readerProbeButton.removeAttribute("aria-busy");
  const stamp = eventId ? formatTimeStamp(probe?.probed_at) : "";
  if (stamp) {
    const rel = formatFeedTime(probe.probed_at);
    readerProbeTime.textContent = rel && rel !== stamp ? `上次深挖：${stamp}（${rel}）` : `上次深挖：${stamp}`;
    readerProbeTime.hidden = false;
  } else {
    readerProbeTime.textContent = "";
    readerProbeTime.hidden = true;
  }
}

async function submitReaderProbe() {
  const event = readerEntry?.event;
  const eventId = event?.memory_id;
  if (!readerDialog.open || !canProbeReader(readerEntry) || eventProbeRequests.has(eventId)) return;
  const request = new AbortController();
  const isCurrent = () => readerDialog.open && readerEntry?.event.memory_id === eventId;
  eventProbeRequests.set(eventId, request);
  readerProbeStatus.textContent = "";
  syncReaderProbeButton();
  try {
    const startEpoch = detailCacheEpoch;
    const startVersion = eventDetailVersions.get(eventId) || 0;
    const payload = await api(`/api/events/${encodeURIComponent(eventId)}/probe`, "POST", undefined, request.signal);
    if (request.signal.aborted) return;
    if (payload?.ok !== true) throw new Error("Invalid probe response");

    const {probe} = payload;
    const sameEpoch = detailCacheEpoch === startEpoch;
    const detailIsCurrent = sameEpoch
      && (eventDetailVersions.get(eventId) || 0) === startVersion;
    const stale = payload.stale || !probe;
    const cacheable = detailIsCurrent && !stale;
    const detail = payload.detail ?? (cacheable ? eventDetailCache.get(eventId) : undefined);
    // 使深挖完成前发起的详情请求失效，防止旧回包覆盖深挖结果。
    invalidateDetail(eventDetailCache, eventDetailVersions, eventId);

    const currentProbe = probe === undefined ? detail?.probe : probe;
    const fields = {...reportProbeFields(currentProbe), probe: currentProbe || null};
    if (sameEpoch && currentProbe !== undefined) updateReportProbe(eventId, fields);

    const useResponse = stale ? sameEpoch && Boolean(detail) : detailIsCurrent;
    if (!useResponse) {
      if (isCurrent()) loadReaderDetail(readerEntry);
      return;
    }

    const nextProbe = fields.probe;
    const updatedDetail = detail && {...detail, probe: nextProbe};
    if (cacheable) {
      if (updatedDetail) eventDetailCache.set(eventId, updatedDetail);
      Object.assign(event, fields);
    }
    if (!isCurrent()) return;

    const entry = readerEntry;
    const previousDetail = entry.detail;
    entry.event.probe = nextProbe;
    if (updatedDetail) {
      readerRequest?.abort();
      entry.detail = updatedDetail;
    } else if (previousDetail) {
      entry.detail = {...previousDetail, probe: nextProbe};
    }
    renderReaderEntry(entry, previousDetail?.story_link);
    if (!detailIsCurrent) loadReaderDetail(entry);
  } catch {
    if (!request.signal.aborted && isCurrent()) readerProbeStatus.textContent = "深挖失败，请稍后重试。";
  } finally {
    if (eventProbeRequests.get(eventId) === request) {
      eventProbeRequests.delete(eventId);
      if (isCurrent()) syncReaderProbeButton();
    }
  }
}

readerProbeButton.addEventListener("click", submitReaderProbe);

for (const button of readerTabButtons) {
  button.addEventListener("click", () => {
    if (button.getAttribute("aria-selected") !== "true") selectReaderTab(button.dataset.readerTab);
  });
}
readerTabs.addEventListener("keydown", event => {
  const visible = readerTabButtons.filter(button => !button.hidden);
  const index = visible.indexOf(event.target);
  if (index === -1) return;
  let next;
  if (event.key === "ArrowLeft") next = (index + visible.length - 1) % visible.length;
  else if (event.key === "ArrowRight") next = (index + 1) % visible.length;
  else if (event.key === "Home") next = 0;
  else if (event.key === "End") next = visible.length - 1;
  else return;
  event.preventDefault();
  visible[next].focus();
  if (next !== index) selectReaderTab(visible[next].dataset.readerTab);
});

async function openReader(event, trigger) {
  resetReaderTabs();
  const entry = {event, reports: latestReports};
  readerEntry = entry;
  readerProbeStatus.textContent = "";
  syncReaderProbeButton();
  if (!readerDialog.open || !readerDialog.contains(trigger)) readerTrigger = trigger;
  readerTitle.textContent = event.title || "详情";
  const badge = element("span", event.source_label || sourceLabel(event.source), "source-badge");
  if (event.source) badge.dataset.source = event.source;
  readerHeaderMeta.replaceChildren(badge);
  if (event.channel_name) readerHeaderMeta.append(element("span", event.channel_name));
  readerMeta.replaceChildren(renderMeta(event, event.video_meta));

  const primary = isHttpUrl(event.primary_url)
    ? event.primary_url
    : (event.sources || []).find(s => isHttpUrl(s?.url))?.url;
  if (isHttpUrl(primary)) {
    readerExternalLink.href = primary;
    readerExternalLink.textContent = event.video_meta ? "去 B 站 ↗" : "原文 ↗";
    readerExternalLink.hidden = false;
  } else {
    readerExternalLink.hidden = true;
    readerExternalLink.removeAttribute("href");
  }

  const loading = element("p", "正在加载全文…", "detail-status");
  loading.setAttribute("role", "status");
  readerBody.replaceChildren(loading);
  readerDialog.style.transform = "";
  if (!readerDialog.open) readerDialog.showModal();
  else $("#reader-close").focus({preventScroll: true});
  readerScroll.scrollTop = 0;
  readerHeader.classList.remove("is-scrolled");
  renderReaderEntry(entry);
  return loadReaderDetail(entry);
}

async function loadReaderDetail(entry) {
  readerRequest?.abort();
  const request = new AbortController();
  readerRequest = request;
  const isCurrent = () => !request.signal.aborted && readerEntry === entry && readerDialog.open;
  const {event} = entry;
  try {
    let detail;
    if (event._isUndercurrent) {
      detail = await api(`/api/undercurrent/${encodeURIComponent(event.memory_id)}`, "GET", undefined, request.signal);
      if (!isCurrent()) return;
    } else {
      do {
        await fetchEventDetail(event.memory_id, request.signal);
        if (!isCurrent()) return;
        detail = eventDetailCache.get(event.memory_id);
      } while (!detail);
    }
    const previousStory = entry.detail?.story_link;
    entry.detail = detail;
    renderReaderEntry(entry, previousStory);
  } catch (error) {
    if (!isCurrent()) return;
    const message = element("p", error.status === 404 ? "这条信息的全文暂不可用。" : error.message, "detail-status");
    message.setAttribute("role", "status");
    const retry = createButton("重试", "btn-tinted");
    retry.addEventListener("click", () => openReader(event, readerTrigger));
    resetReaderTabs();
    readerBody.replaceChildren(message, retry);
  } finally {
    if (readerRequest === request) readerRequest = undefined;
  }
}

$("#reader-close").addEventListener("click", () => readerDialog.close());
$("#reader-footer-close").addEventListener("click", () => readerDialog.close());
readerDialog.addEventListener("click", event => {
  if (event.target === readerDialog) readerDialog.close();
});
readerScroll.addEventListener("scroll", () => {
  readerHeader.classList.toggle("is-scrolled", readerScroll.scrollTop > 4);
}, {passive: true});
readerDialog.addEventListener("close", () => {
  if (readerDialog.open) return;
  readerRequest?.abort();
  readerRequest = undefined;
  resetReaderTabs();
  readerEntry = undefined;
  syncReaderProbeButton();
  readerDialog.classList.remove("is-dragging");
  readerDialog.style.transform = "";
  const target = readerTrigger?.isConnected
    ? readerTrigger
    : ($(".expand-button") || $("#reports") || $("main"));
  readerTrigger = undefined;
  target?.focus({preventScroll: true});
});

/* Swipe the sheet down to dismiss (touch only) */
{
  let startY = 0;
  let offset = 0;
  let startTime = 0;
  let dragging = false;
  const begin = event => {
    if (isDesktop() || event.touches.length !== 1 || event.target.closest("a, button")) return;
    dragging = true;
    offset = 0;
    startY = event.touches[0].clientY;
    startTime = performance.now();
    readerDialog.classList.add("is-dragging");
  };
  const move = event => {
    if (!dragging) return;
    offset = Math.max(0, event.touches[0].clientY - startY);
    readerDialog.style.transform = `translateY(${offset}px)`;
  };
  const end = () => {
    if (!dragging) return;
    dragging = false;
    readerDialog.classList.remove("is-dragging");
    const velocity = offset / Math.max(1, performance.now() - startTime);
    if (offset > 140 || (offset > 40 && velocity > 0.6)) {
      readerDialog.style.transform = "";
      readerDialog.close();
    } else {
      readerDialog.style.transform = "";
    }
  };
  for (const zone of [readerHeader, readerDialog.querySelector(".sheet-grabber")]) {
    zone.addEventListener("touchstart", begin, {passive: true});
    zone.addEventListener("touchmove", move, {passive: true});
    zone.addEventListener("touchend", end, {passive: true});
    zone.addEventListener("touchcancel", end, {passive: true});
  }
}

/* Event Card Actions & Feedback */
const feedbackState = new Map();
// 每次提交反馈的序号（全局递增，退出登录不重置）。成功应答在没有更新的提交时生效：
// 新会话若已提交过更新的反馈，旧应答被丢弃；若还没有，旧应答就是服务端现状的最新消息，照常采用，
// 否则下一次只改投票会把空批注写回去。
let feedbackSeq = 0;
// 每条内容一条串行反馈队列，按条目存放、退出登录不清空：同一条内容跨会话也按提交顺序写入，
// 较早的请求不会在服务端覆盖之后的批注。
const feedbackQueues = new Map();
// 反馈状态只同步到仍在页面上的卡片（日报、事务邮件等任意列表）。每张卡片的反馈区带
// data-feedback-id，刷新函数以该节点为键存进 WeakMap：不需要按视图登记或清空，某个列表
// 重建时不会抹掉其他列表的卡片，被替换掉的卡片离开 DOM 后也不再被任何地方引用，可以回收。
const feedbackAppliers = new WeakMap();

function notifyFeedback(eventId) {
  const id = String(eventId);
  for (const node of document.querySelectorAll("[data-feedback-id]")) {
    if (node.dataset.feedbackId === id) feedbackAppliers.get(node)?.();
  }
}

/* Chat channel value tiers (shared by report cards, memory weekly review and channel management) */
const pendingChannelTiers = new Set();

function channelTierAction(row, suffix = "群") {
  return row.tier === "high" ? `设为普通${suffix}` : `设为高价值${suffix}`;
}

async function toggleChannelTier(row) {
  const key = sourceChannelKey(row);
  if (pendingChannelTiers.has(key)) return undefined;
  pendingChannelTiers.add(key);
  try {
    const updated = await api("/api/channels/tiers", "PUT", {
      source: row.source,
      channel_id: row.channel_id,
      channel_name: row.channel_name || "",
      tier: row.tier === "high" ? "normal" : "high",
    });
    updateReportChannelTier(updated);
    notify(`「${updated.channel_name || updated.channel_id}」已设为${updated.tier === "high" ? "高价值群聊" : "普通群聊"}`);
    return updated;
  } finally {
    pendingChannelTiers.delete(key);
  }
}

function syncChannelTierButton(button, row) {
  const action = channelTierAction(row);
  const name = row.channel_name || row.channel_id;
  button.textContent = button.dataset.showChannelName === "true" ? `${action} · ${name}` : action;
  button.setAttribute("aria-label", `${action}（${name}）`);
  button.dataset.tier = row.tier === "high" ? "high" : "normal";
}

function channelTierButton(row, showChannelName = false, onChange) {
  const button = createButton(null, "channel-tier-button");
  button.dataset.channelTierKey = sourceChannelKey(row);
  button.dataset.showChannelName = String(showChannelName);
  syncChannelTierButton(button, row);
  button.addEventListener("click", async () => {
    if (button.getAttribute("aria-disabled") === "true") return;
    button.setAttribute("aria-disabled", "true");
    try {
      const updated = await toggleChannelTier(row);
      if (updated) {
        row.tier = updated.tier;
        syncChannelTierButton(button, row);
        onChange?.(updated);
      }
    } catch (error) {
      status(error.message);
    } finally {
      button.removeAttribute("aria-disabled");
    }
  });
  return button;
}

function resolvePrimaryUrl(event) {
  const sources = Array.isArray(event.sources) ? event.sources.filter(source => isHttpUrl(source?.url)) : [];
  const fallback = sources.find(source => source.source === event.source) || sources[0];
  const hasPrimary = isHttpUrl(event.primary_url);
  const primary = hasPrimary ? event.primary_url : fallback?.url;
  return {primary, sources, fallback, hasPrimary};
}

function renderEventFooter(event, video) {
  const wrapper = element("div");
  const footer = element("div", null, "event-footer");
  const actions = element("div", null, "event-actions");
  const curate = element("div", null, "event-curate");

  const storedState = feedbackState.get(event.memory_id);
  const currentVote = storedState ? storedState.vote : event.vote;
  const currentNote = storedState ? storedState.note : (event.note || "");
  const hasFullContent = event.has_full_content !== false;

  if (hasFullContent) {
    const readBtn = createButton("阅读全文", "expand-button");
    readBtn.addEventListener("click", () => openReader(event, readBtn));
    actions.append(readBtn);
  }

  const {primary, sources, fallback, hasPrimary} = resolvePrimaryUrl(event);
  const isVideoLink = video && (hasPrimary || !fallback?.source || fallback.source === "bilibili");
  const link = externalLink(isVideoLink ? "去 B 站 ↗" : "原文 ↗", primary, "original-link");
  if (link) actions.append(link);

  const seenUrls = new Set([primary]);
  const seenChannels = new Set();
  const secondary = [];
  for (const source of sources) {
    const channel = (source.channel_id || source.channel_name) ? sourceChannelKey(source) : null;
    if (seenUrls.has(source.url) || (channel && seenChannels.has(channel))) continue;
    seenUrls.add(source.url);
    if (channel) seenChannels.add(channel);
    const label = [sourceLabel(source.source), source.channel_name, source.author].filter(Boolean).join(" · ");
    secondary.push(externalLink(`${label} ↗`, source.url, "source-link"));
  }
  actions.append(...secondary.slice(0, 2));
  if (secondary.length > 2) {
    const label = `+${secondary.length - 2} 个来源`;
    const toggle = createButton(label, "source-more-btn");
    toggle.setAttribute("aria-expanded", "false");
    const extra = element("div", null, "extra-sources");
    extra.hidden = true;
    extra.append(...secondary.slice(2));
    toggle.addEventListener("click", () => {
      extra.hidden = !extra.hidden;
      toggle.setAttribute("aria-expanded", String(!extra.hidden));
      toggle.textContent = extra.hidden ? label : "收起来源";
    });
    actions.append(toggle, extra);
  }

  const noteBar = element("form", null, "feedback-note-bar");
  noteBar.hidden = !currentNote;
  const noteInput = element("input");
  noteInput.type = "text";
  noteInput.placeholder = "写下批注…";
  noteInput.enterKeyHint = "done";
  noteInput.setAttribute("aria-label", "批注");
  noteInput.value = currentNote;
  // 用户在这个输入框里改过内容后，外部同步不再覆盖它，避免吞掉正在写的批注。
  let noteEdited = false;
  noteInput.addEventListener("input", () => { noteEdited = true; });
  const noteSave = element("button", "保存", "primary");
  noteSave.type = "submit";
  noteBar.append(noteInput, noteSave);

  const noteToggle = hasFullContent ? createButton(null, "note-toggle-btn") : null;
  if (noteToggle) {
    noteToggle.append(icon("pencil"));
    noteToggle.setAttribute("aria-label", currentNote ? "已批注" : "批注");
    noteToggle.title = currentNote ? "已批注" : "批注";
    noteToggle.setAttribute("aria-expanded", String(!noteBar.hidden));
    noteToggle.dataset.hasNote = String(Boolean(currentNote.trim()));
    noteToggle.addEventListener("click", () => {
      const opening = noteBar.hidden;
      noteBar.hidden = !opening;
      noteToggle.setAttribute("aria-expanded", String(opening));
      if (opening) noteInput.focus();
    });
  }

  const voteButtons = [];
  function applyFeedbackState() {
    const state = feedbackState.get(event.memory_id);
    const vote = state ? state.vote : event.vote;
    voteButtons.forEach((peer, index) => {
      peer.setAttribute("aria-pressed", String((index === 0 ? 1 : -1) === vote));
    });
    for (const peer of [...voteButtons, noteSave]) peer.disabled = Boolean(state?.pending);
    // 同步批注正文：刷新后的新卡片也要拿到刚保存的批注，否则下一次投票会提交空批注。
    const note = state ? state.note : (event.note || "");
    if (!noteEdited) noteInput.value = note;
    if (noteToggle) {
      const hasNote = Boolean((note || "").trim());
      noteToggle.dataset.hasNote = String(hasNote);
      noteToggle.setAttribute("aria-label", hasNote ? "已批注" : "批注");
      noteToggle.title = hasNote ? "已批注" : "批注";
    }
  }

  async function submitFeedback(voteValue) {
    const existing = feedbackState.get(event.memory_id);
    if (existing?.pending) return;
    const submittedNote = noteInput.value;
    const previous = {
      vote: existing ? existing.vote : event.vote,
      note: existing ? existing.note : (event.note || ""),
      pending: false,
    };
    const seq = ++feedbackSeq;
    const id = event.memory_id;
    const noNewer = () => { const state = feedbackState.get(id); return !state || state.seq <= seq; };
    const isOwn = () => feedbackState.get(id)?.seq === seq;
    // 提交期间批注按已提交的正文显示；这期间重新渲染出的卡片因此也带着这段批注。
    feedbackState.set(id, {...previous, note: submittedNote, pending: true, seq});
    notifyFeedback(id);
    const request = (feedbackQueues.get(id) || Promise.resolve())
      .then(() => api("/api/feedback", "POST", {event_id: id, vote: voteValue, note: submittedNote}));
    feedbackQueues.set(id, request.catch(() => {}));
    try {
      await request;
      invalidateDetail(eventDetailCache, eventDetailVersions, id);
      if (!noNewer()) return; // 已有更新的提交：以它为准，不改状态、不提示
      event.vote = voteValue;
      event.note = submittedNote;
      feedbackState.set(event.memory_id, {vote: voteValue, note: submittedNote, pending: false, seq});
      if (noteInput.value === submittedNote) noteEdited = false;
      const hasNote = Boolean(submittedNote.trim());
      // 普通确认：不挤掉仍有效的草稿提醒；登录页上不提示。
      if (signedIn()) notify(hasNote ? "反馈与批注已保存" : (voteValue === 1 ? "将多推荐此类内容" : "将减少此类内容"));
      notifyFeedback(id);
    } catch (error) {
      // 失败只回退本会话里这次提交留下的状态；退出登录后，新会话已从服务端读到现状，不必再动。
      if (!isOwn()) return;
      feedbackState.set(id, {...previous, seq});
      status(error.message);
      notifyFeedback(id);
    }
  }

  if (hasFullContent) {
    for (const [vote, glyph, label] of [[1, "thumbs-up", "多关注"], [-1, "thumbs-down", "降低频率"]]) {
      const button = createButton(null, "vote-btn");
      button.append(icon(glyph));
      button.setAttribute("aria-label", label);
      button.title = label;
      button.setAttribute("aria-pressed", String(vote === currentVote));
      button.addEventListener("click", () => submitFeedback(vote));
      voteButtons.push(button);
    }
  }

  noteBar.addEventListener("submit", e => {
    e.preventDefault();
    const state = feedbackState.get(event.memory_id);
    const activeVote = state ? state.vote : event.vote;
    if (!noteInput.value.trim() && activeVote !== 1 && activeVote !== -1) {
      status("请输入批注内容，或直接点赞 / 点踩。");
      noteInput.focus();
      return;
    }
    submitFeedback(activeVote === -1 ? -1 : 1);
  });

  if (hasFullContent) {
    wrapper.dataset.feedbackId = String(event.memory_id);
    feedbackAppliers.set(wrapper, applyFeedbackState);
    if (storedState?.pending) applyFeedbackState();
  }

  curate.append(...voteButtons);
  if (noteToggle) curate.append(noteToggle);

  footer.append(actions, curate);
  wrapper.append(footer);
  if (hasFullContent) wrapper.append(noteBar);
  const chatChannels = Array.isArray(event.chat_channels) ? event.chat_channels : [];
  if (chatChannels.length) {
    const tierRow = element("div", null, "event-tier-row");
    for (const channel of chatChannels) tierRow.append(channelTierButton(channel, chatChannels.length > 1));
    wrapper.append(tierRow);
  }
  return wrapper;
}

function reportEvent(event) {
  const firstSource = event.sources?.[0];
  const source = event.source || firstSource?.source || (event.video_meta ? "bilibili" : "");
  return {
    ...event,
    source,
    source_label: event.source_label || sourceLabel(source),
    channel_name: event.channel_name || firstSource?.channel_name,
    author: event.author || firstSource?.author,
    timestamp: event.timestamp || firstSource?.timestamp,
  };
}

const interactiveSelector = "a, button, input, textarea, select, label, summary, form, details, .image-button";

function renderEvent(event, images, mediaOptions) {
  const card = element("article", null, "event-card");
  const video = event.video_meta;
  const title = element("h3", null, "event-title");
  title.textContent = event.title;
  card.append(renderMeta(event, video), title);

  const preview = element("div", null, "event-preview");
  const media = renderPreviewMedia(images, video, mediaOptions);
  const copy = element("div", null, "event-copy");
  if (event.user_note) {
    copy.append(element("p", `批注：${event.user_note}`, "user-note"));
  }
  const emailMeta = event.email_meta || event.meta?.email;
  if (emailMeta?.action_hint) {
    copy.append(element("p", `建议动作：${emailMeta.action_hint}`, "email-action-hint"));
  }
  if (event.discovery_reason) {
    copy.append(element("p", `推荐依据：${event.discovery_reason}`, "discovery-reason"));
  }
  if (event.summary) copy.append(element("p", event.summary, "event-summary"));
  if (event.story_link?.delta) {
    const {delta, shift} = event.story_link;
    copy.append(element("p", `今日增量：${delta}${shift ? ` · 风向：${shift}` : ""}`, "story-delta-callout"));
  }
  const points = textList(event.key_points, "key-points");
  if (points.childElementCount) copy.append(points);
  if (media) preview.append(media);
  if (copy.childElementCount) preview.append(copy);
  if (media && video && copy.childElementCount) preview.classList.add("has-cover");
  if (preview.childElementCount) card.append(preview);

  card.append(renderEventFooter(event, video));

  if (event.has_full_content !== false) {
    // 整张卡片可点开阅读（与 Apple News 一致），内部链接与按钮保持各自行为。
    card.classList.add("is-tappable");
    const isPlain = target => {
      const hit = target.closest(interactiveSelector);
      return !hit || !card.contains(hit);
    };
    card.addEventListener("click", clickEvent => {
      if (!isPlain(clickEvent.target)) return;
      if (String(window.getSelection?.() || "").trim()) return;
      openReader(event, card.querySelector(".expand-button") || card);
    });
    card.addEventListener("pointerdown", pointerEvent => {
      if (pointerEvent.pointerType === "touch" && isPlain(pointerEvent.target)) card.classList.add("is-pressed");
    });
    for (const type of ["pointerup", "pointercancel", "pointerleave"]) {
      card.addEventListener(type, () => card.classList.remove("is-pressed"));
    }
  }
  return card;
}

/* Reports View */
let latestReports = [];
let activeReportIndex = 0;
const inFlightReportLoads = new Map();
const renderedReportEvents = new WeakMap();

async function loadHistoricalReport(idx, focusTarget) {
  const rep = latestReports[idx];
  const reportId = rep?.memory_id;
  if (!rep?.summary_only || !reportId) return;
  const listRef = latestReports;
  rep._loading = true;
  delete rep._loadError;
  renderActiveReport(focusTarget);
  const existing = inFlightReportLoads.get(reportId);
  if (existing) {
    existing.focusTarget = focusTarget;
    return existing.promise;
  }
  const entry = {focusTarget, promise: null};
  entry.promise = (async () => {
    try {
      const full = await api(`/api/reports/${encodeURIComponent(reportId)}`);
      if (latestReports !== listRef) return;
      const curIdx = latestReports.findIndex(item => item?.memory_id === reportId);
      if (curIdx === -1) return;
      latestReports[curIdx] = full;
      if (activeReportIndex === curIdx) renderActiveReport(entry.focusTarget);
    } catch (error) {
      if (latestReports !== listRef) return;
      const curIdx = latestReports.findIndex(item => item?.memory_id === reportId);
      if (curIdx === -1) return;
      const target = latestReports[curIdx];
      target._loading = false;
      target._loadError = error.message || "加载失败，请稍后重试。";
      if (activeReportIndex === curIdx) renderActiveReport(entry.focusTarget);
      status(error.message);
    } finally {
      if (inFlightReportLoads.get(reportId) === entry) inFlightReportLoads.delete(reportId);
    }
  })();
  inFlightReportLoads.set(reportId, entry);
  return entry.promise;
}

function applyReportProbe(reports, eventId, fields) {
  for (const report of reports) {
    for (const event of report.content?.events || []) {
      if (event.memory_id !== eventId) continue;
      Object.assign(event, fields);
      if (!fields.probe) delete event.meta?.probe;
      const rendered = renderedReportEvents.get(event);
      if (rendered) Object.assign(rendered, fields);
    }
  }
}

function updateReportProbe(eventId, fields) {
  applyReportProbe(latestReports, eventId, fields);
  pendingReportReload?.probeUpdates.set(eventId, fields);
  for (const card of $("#reports").querySelectorAll("[data-report-event-id]")) {
    if (card.dataset.reportEventId === String(eventId)) syncProbeBadge(card.querySelector(".probe-badge"), fields);
  }
}

// 群聊分级改动后，同步所有已加载日报里引用该群的条目，并就地更新当前渲染的卡片。
function updateReportChannelTier(updated) {
  const key = sourceChannelKey(updated);
  const affected = new Map();
  for (const report of latestReports) {
    for (const event of report.content?.events || []) {
      const channel = event.chat_channels?.find(row => sourceChannelKey(row) === key);
      if (!channel) continue;
      channel.tier = updated.tier;
      event.channel_tier = event.chat_channels.some(row => row.tier === "high") ? "high" : "normal";
      if (!affected.has(event.memory_id)) affected.set(event.memory_id, []);
      affected.get(event.memory_id).push({event, channel});
    }
  }
  for (const card of document.querySelectorAll("[data-report-event-id]")) {
    for (const {event, channel} of affected.get(card.dataset.reportEventId) || []) {
      syncReportTierBadge(card.querySelector(".report-tier-badge"), event);
      for (const button of card.querySelectorAll("[data-channel-tier-key]")) {
        if (button.dataset.channelTierKey === key) syncChannelTierButton(button, channel);
      }
    }
  }
}
const weekdayNames = ["星期日", "星期一", "星期二", "星期三", "星期四", "星期五", "星期六"];

function editionName(row) {
  return row.edition === "am" ? "早报" : row.edition === "pm" ? "晚报" : (row.content?.headline || "日报");
}

function editionShortLabel(row) {
  const day = (row.day || "").slice(5) || row.day;
  return `${day} ${editionName(row)}`.trim();
}

function formatReportDay(day) {
  const date = new Date(`${day}T00:00:00`);
  if (Number.isNaN(date.getTime())) return day || "";
  const today = new Date();
  const sameDay = date.toDateString() === today.toDateString();
  const yesterday = new Date(today);
  yesterday.setDate(today.getDate() - 1);
  const prefix = sameDay ? "今天 · " : date.toDateString() === yesterday.toDateString() ? "昨天 · " : "";
  const year = date.getFullYear() === today.getFullYear() ? "" : `${date.getFullYear()}年`;
  return `${prefix}${year}${date.getMonth() + 1}月${date.getDate()}日 ${weekdayNames[date.getDay()]}`;
}

function renderOverview(content, groups, jumpToSource) {
  const overview = element("section", null, "report-overview");
  const top = element("div", null, "overview-top");
  top.append(element("h3", "本期要点"));
  overview.append(top);

  const highlights = textList(content.overview?.highlights, "overview-highlights");
  overview.append(highlights.childElementCount ? highlights : element("p", "暂无要点摘要。", "report-note"));
  if (content.overview?.email_digest_note) {
    overview.append(element("p", content.overview.email_digest_note, "report-note email-digest-note"));
  }

  if (groups.size) {
    const drawer = element("details", null, "overview-drawer");
    const summary = element("summary");
    summary.append(element("span", `各来源速览 · ${numberFormat.format(groups.size)} 个来源`), icon("chevron-down"));
    drawer.append(summary);
    const grid = element("div", null, "source-overviews");
    for (const group of groups.values()) {
      const info = group.overview;
      const button = createButton(null, "source-overview");
      const cardHeading = element("span", null, "source-overview-heading");
      cardHeading.append(
        sourceDot(group.source),
        element("span", group.label),
        element("span", `${info?.count ?? group.events.length} 条`, "source-overview-count"),
      );
      button.append(cardHeading);
      if (info?.summary) button.append(element("span", info.summary, "source-overview-summary"));
      const titles = info?.top_titles ?? group.events.slice(0, 3).map(event => event.title);
      if (titles.length) {
        const list = element("span", null, "source-overview-titles");
        for (const t of titles) list.append(element("span", t));
        button.append(list);
      }
      button.addEventListener("click", () => {
        drawer.open = false;
        jumpToSource(group);
      });
      grid.append(button);
    }
    drawer.append(grid);
    overview.append(drawer);
  }
  if (content.llm_enabled === false) {
    overview.append(element("p",
      "当前为本地规则摘要。配置 MAGPIE_API_KEY 可开启 LLM 深度综合与封面解读。",
      "report-note llm-note"));
  }
  return overview;
}

function scrollToElement(target) {
  if (!target) return;
  const navBottom = $("#navbar").getBoundingClientRect().bottom;
  const filters = $("#reports .report-filters");
  const filterHeight = filters && !isDesktop() ? filters.offsetHeight : 0;
  const top = target.getBoundingClientRect().top + window.scrollY - navBottom - filterHeight - 8;
  if (window.scrollY > top || isDesktop()) window.scrollTo({top: Math.max(0, top), behavior: "smooth"});
}

function renderReportsEmpty() {
  const container = $("#reports");
  const head = element("div", null, "large-title-block");
  head.append(element("h2", "日报", "large-title"), element("p", "新的早晚报生成后会出现在这里。", "large-subtitle"));
  const empty = element("div", null, "report-overview");
  empty.append(element("p", "暂无日报。可前往「采集与设置」立即采集并生成。", "report-note"));
  container.replaceChildren(head, empty);
  $("#sidebar-reports").replaceChildren();
}

function renderActiveReport(focusTarget) {
  const container = $("#reports");
  if (!latestReports.length) {
    renderReportsEmpty();
    updateNavTitle();
    return;
  }

  activeReportIndex = Math.max(0, Math.min(activeReportIndex, latestReports.length - 1));
  const row = latestReports[activeReportIndex];
  const content = row.content;
  updateNavTitle();

  const groups = new Map();
  for (const info of content.overview?.by_source || []) {
    groups.set(info.source, {source: info.source, label: info.label || sourceLabel(info.source), overview: info, events: []});
  }
  const events = content.events || [];
  for (const rawEvent of events) {
    const event = reportEvent(rawEvent);
    renderedReportEvents.set(rawEvent, event);
    const bucket = event.highlighted ? "manual" : event.source;
    const bucketLabel = event.highlighted ? sourceLabel("manual") : event.source_label;
    if (!groups.has(bucket)) groups.set(bucket, {source: bucket, label: bucketLabel, events: []});
    groups.get(bucket).events.push(event);
  }
  for (const [key, group] of groups) {
    if (!group.events.length) groups.delete(key);
  }

  const workspace = element("div", null, "reports-workspace");
  const sidebar = document.createDocumentFragment();

  /* Hero (large title) */
  const hero = element("header", null, "large-title-block report-hero");
  const highlightedCount = events.filter(event => event.highlighted).length;
  const regularCount = events.length - highlightedCount;
  const totalCount = row.summary_only && typeof row.event_count === "number" ? row.event_count : events.length;
  const countLabel = highlightedCount
    ? `主报 ${numberFormat.format(regularCount)} 条 · 投喂 ${numberFormat.format(highlightedCount)} 条`
    : `共 ${numberFormat.format(totalCount)} 条`;
  const meta = element("p", null, "hero-meta");
  meta.append(element("span", countLabel));
  if (content.llm_enabled === false) meta.append(element("span", "本地规则摘要", "status-pill"));
  hero.append(element("p", formatReportDay(row.day), "hero-date"), element("h2", content.headline || editionName(row), "large-title"), meta);

  /* Editions: chips on phone, sidebar on desktop */
  const editionStrip = element("div", null, "edition-strip");
  editionStrip.setAttribute("role", "group");
  editionStrip.setAttribute("aria-label", "切换期刊");
  const railEditionCard = element("section", null, "rail-card");
  railEditionCard.append(element("h3", "近期日报"));
  const railEditionList = element("div", null, "rail-list");
  let nextStripFocus;
  let nextRailFocus;

  const selectEdition = (idx, focus) => {
    activeReportIndex = idx;
    const target = latestReports[idx];
    if (target?.summary_only) {
      loadHistoricalReport(idx, focus);
    } else {
      renderActiveReport(focus);
    }
    window.scrollTo({top: 0, behavior: "smooth"});
  };
  latestReports.forEach((rep, idx) => {
    const label = editionShortLabel(rep);
    const count = typeof rep.event_count === "number" ? rep.event_count : (rep.content?.events || []).length;
    const stripBtn = createButton(label, "edition-chip");
    stripBtn.setAttribute("aria-pressed", String(idx === activeReportIndex));
    stripBtn.addEventListener("click", () => selectEdition(idx, "strip"));
    if (idx === activeReportIndex) nextStripFocus = stripBtn;
    editionStrip.append(stripBtn);

    const railBtn = createButton(null, "rail-btn");
    railBtn.setAttribute("aria-pressed", String(idx === activeReportIndex));
    railBtn.append(element("span", label), element("span", String(count), "rail-count"));
    railBtn.addEventListener("click", () => selectEdition(idx, "rail"));
    if (idx === activeReportIndex) nextRailFocus = railBtn;
    railEditionList.append(railBtn);
  });
  railEditionCard.append(railEditionList);
  editionStrip.hidden = latestReports.length <= 1;

  if (row.summary_only) {
    const bodyCard = element("div", null, row._loadError ? "report-overview report-error" : "report-overview");
    if (row._loadError) {
      const retry = createButton("重试", "btn-tinted");
      retry.addEventListener("click", () => loadHistoricalReport(activeReportIndex, focusTarget));
      bodyCard.append(element("p", row._loadError, "report-note"), retry);
    } else {
      bodyCard.append(element("p", "正在加载该期日报…", "report-note"));
    }
    sidebar.append(railEditionCard);
    workspace.append(hero, editionStrip, bodyCard);
    container.replaceChildren(workspace);
    $("#sidebar-reports").replaceChildren(sidebar);
    $("#sidebar-reports").hidden = currentView !== "reports";
    if (focusTarget === "strip") nextStripFocus?.focus({preventScroll: true});
    else if (focusTarget === "rail") nextRailFocus?.focus({preventScroll: true});
    updateScrollState();
    return;
  }

  /* Source filters: sticky chips on phone, sidebar on desktop */
  const filters = element("div", null, "report-filters");
  const sourceBar = element("div", null, "source-filters");
  sourceBar.setAttribute("role", "group");
  sourceBar.setAttribute("aria-label", "按来源筛选");
  const channelBar = element("div", null, "channel-filters");
  channelBar.setAttribute("role", "group");
  channelBar.setAttribute("aria-label", "按频道筛选");
  filters.append(sourceBar, channelBar);

  const railSourceCard = element("section", null, "rail-card");
  railSourceCard.append(element("h3", "来源"));
  const railSourceList = element("div", null, "rail-list");
  const railChannelList = element("div", null, "rail-channels");
  railChannelList.hidden = true;
  railSourceCard.append(railSourceList, railChannelList);
  railSourceCard.hidden = !groups.size;

  const empty = element("p", "暂无新条目。", "report-empty");
  const sections = element("div", null, "source-sections");

  const sourceTabButtons = [];
  const railSourceButtons = [];

  function syncPressed(list, activeIndex) {
    list.forEach((btn, i) => btn.setAttribute("aria-pressed", String(i === activeIndex)));
  }

  function selectSource(tabIndex, selectedGroup) {
    syncPressed(sourceTabButtons, tabIndex);
    syncPressed(railSourceButtons, tabIndex);
    sourceTabButtons[tabIndex]?.scrollIntoView?.({block: "nearest", inline: "nearest"});
    for (const group of groups.values()) {
      group.section.hidden = !group.events.length || Boolean(selectedGroup && group !== selectedGroup);
      if (selectedGroup === group) group.section.open = true;
      group.cards.forEach(card => { card.hidden = false; });
    }
    empty.hidden = selectedGroup ? Boolean(selectedGroup.events.length) : Boolean(events.length);
    empty.textContent = selectedGroup ? "该来源暂无条目。" : "暂无新条目。";

    channelBar.replaceChildren();
    railChannelList.replaceChildren();
    // 只有一个来源时，「全部」就等于该来源：始终提供它的频道筛选。
    const channelGroup = selectedGroup || (groups.size === 1 ? groups.values().next().value : null);
    const showChannels = Boolean(channelGroup && channelGroup.channels.size > 1);
    channelBar.hidden = !showChannels;
    railChannelList.hidden = !showChannels;
    if (!showChannels) return;

    const channelNames = [null, ...channelGroup.channels];
    const mobileChannelBtns = [];
    const railChannelBtns = [];

    function selectChannel(chIdx, name) {
      syncPressed(mobileChannelBtns, chIdx);
      syncPressed(railChannelBtns, chIdx);
      channelGroup.cards.forEach((card, index) => {
        card.hidden = name !== null && channelGroup.events[index].channel_name !== name;
      });
    }

    channelNames.forEach((name, chIdx) => {
      const text = name || "全部频道";
      const mBtn = createButton(text, "filter-pill");
      mBtn.setAttribute("aria-pressed", String(chIdx === 0));
      mBtn.addEventListener("click", () => selectChannel(chIdx, name));
      mobileChannelBtns.push(mBtn);
      channelBar.append(mBtn);

      const rBtn = createButton(text, "rail-btn");
      rBtn.setAttribute("aria-pressed", String(chIdx === 0));
      rBtn.addEventListener("click", () => selectChannel(chIdx, name));
      railChannelBtns.push(rBtn);
      railChannelList.append(rBtn);
    });
  }

  function addSourceOption(label, countText, group) {
    const idx = sourceTabButtons.length;
    const mBtn = createButton(null, "filter-pill");
    mBtn.append(element("span", label));
    if (countText) mBtn.append(element("span", countText, "pill-count"));
    mBtn.setAttribute("aria-pressed", "false");
    mBtn.addEventListener("click", () => {
      selectSource(idx, group);
      scrollToElement(sections);
    });
    sourceTabButtons.push(mBtn);
    sourceBar.append(mBtn);

    const rBtn = createButton(null, "rail-btn");
    rBtn.setAttribute("aria-pressed", "false");
    if (group) {
      rBtn.append(sourceDot(group.source));
    } else {
      const all = element("span", null, "src-dot is-all");
      all.append(icon("tray"));
      rBtn.append(all);
    }
    rBtn.append(element("span", label));
    if (countText) rBtn.append(element("span", countText, "rail-count"));
    rBtn.addEventListener("click", () => {
      selectSource(idx, group);
      window.scrollTo({top: 0, behavior: "smooth"});
    });
    railSourceButtons.push(rBtn);
    railSourceList.append(rBtn);
    return idx;
  }

  addSourceOption("全部", String(events.length), null);

  let eagerCards = 0;
  for (const [source, group] of groups) {
    const countStr = String(group.events.length);
    group.tabIndex = addSourceOption(group.label, countStr, group);
    group.section = element("details", null, "source-section");
    group.section.open = true;
    group.channels = new Set(group.events.map(event => event.channel_name).filter(Boolean));
    group.cards = group.events.map(event => {
      const images = proxyImages(event.images);
      let mediaOptions;
      if (images.length && eagerCards < 2) {
        mediaOptions = {loading: "eager", fetchPriority: eagerCards === 0 ? "high" : undefined};
        eagerCards += 1;
      }
      const card = renderEvent(event, images, mediaOptions);
      if (event.memory_id) card.dataset.reportEventId = event.memory_id;
      return card;
    });

    const summary = element("summary", null, "source-section-summary");
    const heading = element("span", null, "source-section-title");
    heading.append(sourceDot(source), element("span", group.label), element("span", countStr, "source-section-count"));
    const toggleLabel = element("span", null, "source-section-toggle");
    toggleLabel.setAttribute("aria-hidden", "true");
    toggleLabel.append(icon("chevron-down"));
    summary.append(heading, toggleLabel);

    const cardsWrap = element("div", null, "source-section-cards");
    cardsWrap.append(...group.cards);
    if (group.cards.length >= 5) {
      const collapseBtn = createButton(`收起「${group.label}」`, "source-section-collapse");
      collapseBtn.addEventListener("click", () => {
        group.section.open = false;
        scrollToElement(group.section);
      });
      cardsWrap.append(collapseBtn);
    }
    group.section.append(summary, cardsWrap);
    sections.append(group.section);
  }

  // 多来源可按来源筛选；即使只有一个来源，只要它包含多个频道也要保留筛选栏。
  const singleGroup = groups.size === 1 ? groups.values().next().value : null;
  filters.hidden = !(groups.size > 1 || singleGroup?.channels.size > 1);
  // 单来源时来源胶囊没有意义（「全部」即该来源），只显示频道筛选。
  sourceBar.hidden = groups.size < 2;
  selectSource(0, null);
  const overview = renderOverview(content, groups, group => {
    selectSource(group.tabIndex, group);
    scrollToElement(sections);
  });

  sidebar.append(railEditionCard, railSourceCard);
  workspace.append(hero, editionStrip, overview, filters, empty, sections);
  container.replaceChildren(workspace);
  $("#sidebar-reports").replaceChildren(sidebar);
  $("#sidebar-reports").hidden = currentView !== "reports";
  if (focusTarget === "strip") nextStripFocus?.focus({preventScroll: true});
  else if (focusTarget === "rail") nextRailFocus?.focus({preventScroll: true});
  updateScrollState();
}

let reportsRequestVersion = 0; // clearReports 也会递增，用于丢弃进行中的成功结果
let reportsCallSeq = 0; // 只在发起新的日报请求时递增，用于判断失败是否已被更新的请求取代
let pendingReportReload;

function finishReportReload() {
  pendingReportReload?.finish();
  pendingReportReload = undefined;
}

async function reports() {
  const version = ++reportsRequestVersion;
  const call = ++reportsCallSeq;
  clearDetailCaches();
  // 并发刷新共用完成信号，由最新请求释放等待的阅读器。
  if (!pendingReportReload) {
    let finish;
    const promise = new Promise(resolve => { finish = resolve; });
    pendingReportReload = {promise, finish};
  }
  const probeUpdates = new Map();
  pendingReportReload.probeUpdates = probeUpdates;
  try {
    const data = await api("/api/reports/latest?full_limit=1");
    if (version !== reportsRequestVersion) return false;
    // 保留刷新日报期间完成的手动深挖。
    for (const [eventId, fields] of probeUpdates) applyReportProbe(data, eventId, fields);
    inFlightReportLoads.clear();
    latestReports = data;
  } catch (error) {
    // 已有更新的日报请求时，较早的失败不再生效；登录失效等其他情况照常抛出。
    if (call !== reportsCallSeq) return false;
    throw error;
  } finally {
    if (version === reportsRequestVersion) finishReportReload();
  }
  renderActiveReport();
  if (latestReports[activeReportIndex]?.summary_only) {
    await loadHistoricalReport(activeReportIndex);
  }
  // 日报成功渲染后，之前的加载失败提示已不再成立。
  if ($("#status .status-text")?.textContent?.startsWith("日报加载失败")) status("");
  return true; // 本次结果已生效
}

function clearReports() {
  reportsRequestVersion += 1;
  inFlightReportLoads.clear();
  finishReportReload();
  readerRequest?.abort();
  readerTopicRequest?.abort();
  for (const request of eventProbeRequests.values()) request.abort();
  eventProbeRequests.clear();
  clearDetailCaches();
  feedbackState.clear();
  latestReports = [];
  activeReportIndex = 0;
  if (lightbox.open) lightbox.close();
  if (readerDialog.open) readerDialog.close();
  $("#reports").replaceChildren();
  $("#sidebar-reports").replaceChildren();
}

const reloadButton = $("#reload-reports");
reloadButton.addEventListener("click", async () => {
  if (reloadButton.getAttribute("aria-busy") === "true") return;
  reloadButton.setAttribute("aria-busy", "true");
  try {
    // 被后续请求取代时结果并未生效，不显示成功提示。
    if (await reports()) notify("日报已是最新");
  } catch (error) {
    status(error.message);
  } finally {
    reloadButton.removeAttribute("aria-busy");
  }
});

/* Memory View (Notes-style list + editor)
 *
 * 每份文档（宪法 / 每条笔记）各自保存状态，编辑器只是其中一份的视图：
 *   confirmed  已确认的可编辑正文（专题只包含手动备注，null 表示尚未读到）
 *   revision   每次提交写入、写入完成都会递增；读取结果只在发起后 revision 未变且无进行中的保存时才采用
 *   pending    最近一次已提交、尚未确认的保存 {text, seq}；草稿判断以它为基准
 *   draft      保存失败时若该文档不在编辑器中，保留失败的正文，直到重试成功或用户主动放弃
 * 所有保存进入同一个串行队列，服务端按提交顺序收到，页面按提交顺序处理响应。
 */
let noteSelectVersion = 0;
let allMemoryNotes = [];
let memoryNotesExpanded = false;
let editorTarget = null;
let saveSeq = 0;
// 每份文档一条串行保存队列，按文档键存放、退出登录也不清空：同一文档跨会话仍按提交顺序写入
// （旧会话已发出的写入完成前，新会话对同一文档的保存会等它），不同文档互不阻塞。
const saveQueues = new Map();
// 会话代次：主动退出或登录过期时递增。队列里尚未发出的保存若属于旧会话，就不再自动发送，
// 避免重新登录后用旧内容覆盖在别处保存的新稿；登录过期时这些正文转为草稿，由用户决定是否再存。
let sessionEpoch = 0;
let memoryListScroll = 0;
const docs = new Map();
const CONSTITUTION = {kind: "constitution"};
const constitutionMeta = {
  title: "个人兴趣宪法",
  type: "constitution",
  description: "用于指导日报筛选、评分权重与破茧探索方向。",
};
const memoryInitialVisible = 12;
const memoryTypeOrder = ["preferences", "entities", "topics", "feedbacks"];
const notesSearchInput = $("#notes-search");
const notesToggleMore = $("#notes-toggle-more");
const noteForm = $("#note-form");
const noteText = $("#note-text");
const noteTextLabel = noteText.labels[0];
const noteSave = $("#note-save");
const noteDirty = $("#note-dirty");
const constitutionRow = $("#constitution-row");
const noteWiki = element("details", null, "topic-wiki");
const noteWikiBody = element("pre");
noteWiki.hidden = true;
noteWiki.style.alignSelf = "stretch";
noteWikiBody.tabIndex = 0;
Object.assign(noteWikiBody.style, {margin: "0", maxHeight: "30vh", overflow: "auto", whiteSpace: "pre-wrap"});
noteWiki.append(element("summary", "专题 Wiki"), noteWikiBody);
noteForm.querySelector(".editor-head").append(noteWiki);

const docKey = target => (target.kind === "constitution" ? "constitution" : `note:${target.id}`);

/* 服务端保存笔记时会去掉正文首尾空白（宪法原样保存）；判断是否有未保存修改时按同样规则比较，
   避免末尾换行之类的差异被当成「未保存」。 */
const PY_WHITESPACE = "\t\n\x0b\x0c\r\x1c-\x1f \x85\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000";
const PY_STRIP = new RegExp(`^[${PY_WHITESPACE}]+|[${PY_WHITESPACE}]+$`, "g");
const pyStrip = text => text.replace(PY_STRIP, ""); // 与 Python str.strip() 相同；JS trim() 还会去掉 BOM

function splitTopicNote(text) {
  const wiki = [];
  const manual = [];
  let section = wiki;
  let fence = "";
  for (const line of text.split(/\r\n?|\n/)) {
    const marker = /^ {0,3}(`{3,}|~{3,})(.*)$/.exec(line);
    if (fence) {
      if (marker?.[1][0] === fence[0] && marker[1].length >= fence.length && /^[ \t]*$/.test(marker[2])) fence = "";
    } else if (marker && (marker[1][0] === "~" || !marker[2].includes("`"))) {
      fence = marker[1];
    } else if (/^ {0,3}#{1,2}(?:[ \t]|$)/.test(line)) {
      if (/^ {0,3}##[ \t]+手动备注(?:[ \t]+#+)?[ \t]*$/.test(line)) {
        if (manual.length) manual.push("");
        section = manual;
        continue;
      }
      section = wiki;
    }
    section.push(line);
  }
  return {wikiText: pyStrip(wiki.join("\n")), manualNote: pyStrip(manual.join("\n"))};
}

function sameText(target, a, b) {
  if (a == null || b == null) return a === b;
  return target.kind === "note" ? pyStrip(a) === pyStrip(b) : a === b;
}

function docState(target) {
  const key = docKey(target);
  if (!docs.has(key)) {
    docs.set(key, {
      target, confirmed: null, wikiText: null, revision: 0, readSeq: 0, appliedRead: 0, appliedMeta: 0,
      pending: null, draft: null, failed: false,
      meta: target.kind === "constitution" ? constitutionMeta : null,
    });
  }
  return docs.get(key);
}

function sameEditorTarget(a, b) {
  return Boolean(a && b) && docKey(a) === docKey(b);
}

const isEditing = target => sameEditorTarget(editorTarget, target);
const hasDraft = target => docs.get(docKey(target))?.draft != null;

function editorBaseline() {
  if (!editorTarget) return "";
  const doc = docState(editorTarget);
  return doc.pending ? doc.pending.text : (doc.confirmed ?? "");
}

function editorIsDirty() {
  return Boolean(editorTarget) && !sameText(editorTarget, noteText.value, editorBaseline());
}

function hasUnsavedMemory() {
  return editorIsDirty() || [...docs.values()].some(doc => doc.pending || doc.draft != null);
}

function confirmDiscard() {
  return !editorIsDirty() || window.confirm("当前修改尚未保存，确定放弃吗？");
}

function syncEditorState(message) {
  const dirty = editorIsDirty();
  const doc = editorTarget && docState(editorTarget);
  noteSave.disabled = !dirty;
  noteDirty.classList.toggle("is-dirty", dirty);
  noteDirty.textContent = dirty
    ? (doc?.failed ? "未保存 · 上次保存失败" : "未保存")
    : doc?.pending ? "正在保存…" : (message || "");
}

/* 只有登录状态下、编辑器可见时才允许把草稿取进编辑器；登录页上一律不动草稿。 */
const signedIn = () => !$("#content").hidden;

function docTitle(target) {
  return docState(target).meta?.title || (target.kind === "constitution" ? "个人兴趣宪法" : "记忆");
}

/* 草稿提醒与草稿绑定：草稿被取回编辑器、保存或放弃后，提醒随之更新或收起。 */
let draftToast = null; // {message, kind: "single" | "stored", target}

function showDraftToast(message, kind, target) {
  // 草稿被取回编辑器后提醒会自动收起；若用户在放弃确认中取消，提醒和「返回编辑」保持不变。
  status(message, {persist: true, keepOnAction: true, actionLabel: "返回编辑", onAction: () => reopenDocument(target)});
  draftToast = {message, kind, target};
}

function draftsInStore() {
  return [...docs.values()].filter(doc => doc.draft != null);
}

function refreshDraftToast() {
  if (!draftToast) return;
  if ($("#status .status-text")?.textContent !== draftToast.message) {
    draftToast = null; // 已被别的提示替换
    return;
  }
  if (draftToast.kind === "single") {
    if (hasDraft(draftToast.target)) return;
    draftToast = null;
    // 这一篇已解决；其他文档若仍有草稿，换成汇总提醒，保留「返回编辑」入口。
    if (!announceStoredDrafts()) status("");
    return;
  }
  const remaining = draftsInStore();
  if (!remaining.length) {
    draftToast = null;
    status("");
  } else if (!hasDraft(draftToast.target) || draftToast.message !== storedDraftsMessage(remaining)) {
    announceStoredDrafts();
  }
}

/* 普通确认（「已保存」等）不挤掉仍有效、需要用户处理的草稿提醒。 */
function notify(message) {
  if (draftToast && $("#status .status-text")?.textContent === draftToast.message) return;
  status(message);
}

/* 告知某份文档留有草稿；登录状态下附带「返回编辑」，登录页上只说明登录后可继续。 */
function announceDraft(target, message) {
  if (!signedIn()) {
    draftToast = null;
    status(`${message}，重新登录后可在「记忆」中继续编辑`, {persist: true});
    return;
  }
  showDraftToast(message, "single", target);
}

/* 宪法入口是否可用只由文档状态决定：读到过正文或有本地草稿即可打开，与哪次加载成功无关。 */
function syncConstitutionRow({failed = false} = {}) {
  const doc = docState(CONSTITUTION);
  const ready = doc.confirmed !== null || doc.draft != null;
  constitutionRow.disabled = !ready;
  constitutionRow.setAttribute("aria-busy", String(!ready && !failed));
  constitutionRow.querySelector(".row-subtitle").textContent = ready
    ? "指导日报筛选、评分权重与破茧探索方向"
    : failed ? "加载失败，再次轻点「记忆」重试" : "正在加载…";
}

/* 编辑器在非用户主动的情况下被切走或清空时（登录过期、保存失败后切换），把未保存的正文转存为草稿。 */
function stashEditorDraft() {
  if (!editorIsDirty()) return;
  const doc = docState(editorTarget);
  doc.draft = noteText.value;
  updateDraftIndicators();
}

function renderEditorHeader() {
  if (!editorTarget) return;
  const {meta, wikiText} = docState(editorTarget);
  const {title, type, description} = meta ?? {};
  const badge = $("#note-type-badge");
  badge.textContent = memoryTypeLabels.get(type) || (type === "constitution" ? "兴趣宪法" : type) || "";
  badge.dataset.tone = type || "";
  badge.hidden = !badge.textContent;
  $("#note-title").textContent = title || "";
  $("#note-desc").textContent = description || "";
  $("#note-desc").hidden = !description;
  const manualOnly = wikiText !== null;
  noteTextLabel.textContent = manualOnly ? "手动备注" : "记忆正文";
  noteText.placeholder = editorTarget.kind === "constitution"
    ? "描述你关注与排除的主题、评分偏好与破茧方向…"
    : manualOnly ? "填写手动备注…" : "";
}

function renderEditorWiki(wikiText) {
  noteWikiBody.textContent = wikiText ?? "";
  noteWiki.hidden = !wikiText;
}

function markCurrentRow() {
  for (const peer of document.querySelectorAll("#memory .memory-note-btn")) {
    const current = editorTarget?.kind === "constitution"
      ? peer === constitutionRow
      : editorTarget?.kind === "note" && peer.dataset.memoryId === editorTarget.id;
    if (current) peer.setAttribute("aria-current", "true");
    else peer.removeAttribute("aria-current");
  }
}

function enterEditingView() {
  if (isDesktop() || $("#memory").classList.contains("is-editing")) return;
  memoryListScroll = window.scrollY;
  $("#memory").classList.add("is-editing");
  document.body.classList.add("memory-editing");
  window.scrollTo(0, 0);
  updateScrollState();
}

/* 读取：只在发起后没有新的写入时才采用结果，避免过期读取盖过刚保存的正文。 */
async function readDocument(target) {
  const doc = docState(target);
  const revision = doc.revision;
  const readId = ++doc.readSeq;
  const data = target.kind === "constitution"
    ? await api("/api/constitution")
    : await api("/api/memory/notes/" + encodeURIComponent(target.id));
  // 主动退出会替换全部文档状态：退出前发出的读取不属于当前文档实例，结果一律丢弃。
  if (docs.get(docKey(target)) !== doc) return docState(target);
  // 笔记信息只取最新发起的那次读取（我们不写它，所以只需按读取顺序判断）；
  // 正文还要额外让位于读取发起后的写入，见下方 fresh。
  if (target.kind === "note" && readId > doc.appliedMeta) {
    doc.meta = {title: data.title, type: data.type, description: data.description};
    doc.appliedMeta = readId;
  }
  const fresh = doc.revision === revision && !doc.pending && readId > doc.appliedRead;
  if (fresh || doc.confirmed === null) {
    // 必须在更新已确认正文之前判断编辑框是否干净，否则旧正文会被误判为草稿。
    const editorWasClean = isEditing(target) && !editorIsDirty();
    const text = typeof data.text === "string" ? data.text : "";
    // 旧版接口会把 PUT 的 text 当作完整正文。服务端提供专题专用字段时才发送手动备注。
    const wikiText = typeof data.wiki_text === "string" ? data.wiki_text : null;
    const manualNote = typeof data.manual_note === "string" ? data.manual_note : null;
    if (target.kind === "note" && data.type === "topics" && (wikiText !== null || manualNote !== null)) {
      const legacy = wikiText === null || manualNote === null ? splitTopicNote(text) : {};
      doc.confirmed = manualNote ?? legacy.manualNote;
      doc.wikiText = wikiText ?? legacy.wikiText;
    } else {
      doc.confirmed = text;
      doc.wikiText = null;
    }
    doc.appliedRead = readId;
    if (isEditing(target)) renderEditorWiki(doc.wikiText);
    if (editorWasClean && !sameText(target, noteText.value, doc.confirmed)) {
      noteText.value = doc.confirmed;
      syncEditorState();
    }
  }
  if (isEditing(target)) renderEditorHeader();
  if (target.kind === "constitution") syncConstitutionRow();
  return doc;
}

/* 编辑器干净时，把文档的最新已确认正文同步进编辑框。 */
function refreshEditorFrom(target) {
  if (!isEditing(target) || editorIsDirty()) return;
  const doc = docState(target);
  if (doc.pending || doc.confirmed === null) return;
  if (!sameText(target, noteText.value, doc.confirmed)) noteText.value = doc.confirmed;
  syncEditorState();
}

function openEditor(target, {auto = false} = {}) {
  if (!signedIn()) return false; // 登录页上不打开，草稿留在文档状态里
  const doc = docState(target);
  editorTarget = target;
  renderEditorHeader();
  noteWiki.open = true;
  renderEditorWiki(doc.wikiText);
  // 保存失败留下的草稿优先，其次是进行中的保存，最后是已确认正文。
  noteText.value = doc.draft ?? (doc.pending ? doc.pending.text : (doc.confirmed ?? ""));
  doc.draft = null; // 草稿已回到编辑框，之后按普通未保存内容对待
  $("#note-empty").hidden = true;
  noteForm.hidden = false;
  syncEditorState();
  markCurrentRow();
  updateDraftIndicators();
  if (!auto) enterEditingView();
  return true;
}

function resetMemoryEditor() {
  noteSelectVersion += 1;
  editorTarget = null;
  noteText.value = "";
  renderEditorWiki("");
  noteForm.hidden = true;
  $("#note-empty").hidden = false;
  $("#memory").classList.remove("is-editing");
  document.body.classList.remove("memory-editing");
  markCurrentRow();
}

function closeEditor() {
  if (!confirmDiscard()) return;
  const restore = memoryListScroll;
  resetMemoryEditor();
  window.scrollTo(0, restore);
  updateScrollState();
}
$("#note-close").addEventListener("click", closeEditor);

function updateDraftIndicators() {
  constitutionRow.dataset.draft = String(hasDraft(CONSTITUTION));
  for (const row of document.querySelectorAll("#notes .memory-note-btn")) {
    row.dataset.draft = String(hasDraft({kind: "note", id: row.dataset.memoryId}));
  }
  refreshDraftToast();
}

function selectConstitution(options = {}) {
  // 任何新的选择都作废尚在加载中的笔记请求，避免其晚到后覆盖当前编辑内容。
  noteSelectVersion += 1;
  if (isEditing(CONSTITUTION)) {
    // 重选当前项：保留草稿，只在手机上进入编辑视图。
    if (!options.auto) enterEditingView();
    markCurrentRow();
    return;
  }
  const doc = docState(CONSTITUTION);
  if (doc.confirmed === null && doc.draft == null) return;
  if (!confirmDiscard()) return;
  openEditor(CONSTITUTION, options);
}
constitutionRow.addEventListener("click", () => selectConstitution());

async function selectMemoryNote(note, {auto = false} = {}) {
  const target = {kind: "note", id: note.memory_id};
  const doc = docState(target);
  if (!doc.meta && note.title) doc.meta = {title: note.title, type: note.type, description: note.description};
  if (isEditing(target)) {
    noteSelectVersion += 1;
    if (!auto) enterEditingView();
    // 重选当前笔记且没有草稿：重新读取，拿到其他设备上的修改与最新的笔记信息。
    if (!editorIsDirty() && !doc.pending) {
      try {
        await readDocument(target);
      } catch (error) {
        status(error.message);
      }
    }
    return;
  }
  if (!confirmDiscard()) return;
  // 本地已有该笔记的草稿或进行中的保存：直接打开（断网时也可用），不必先读网络。
  if (doc.meta && (doc.draft != null || doc.pending)) {
    noteSelectVersion += 1;
    openEditor(target, {auto});
    return;
  }
  const version = ++noteSelectVersion;
  const targetAtRequest = editorTarget;
  const textAtRequest = noteText.value;
  const dirtyAtRequest = editorIsDirty(); // 为真说明用户刚刚已确认放弃这段文字
  try {
    await readDocument(target);
    // 回填前核对：期间没有发生新的选择，且当前视图仍是记忆。
    if (version !== noteSelectVersion || currentView !== "memory" || editorTarget !== targetAtRequest) return;
    // 切换前重新检查当前文档：等待期间它可能刚变为未保存（例如保存失败），或用户又改了内容。
    if (editorIsDirty() && !(dirtyAtRequest && noteText.value === textAtRequest)) {
      if (noteText.value === textAtRequest) {
        // 用户没再输入，是保存失败让它变成了未保存：保留为草稿后照常切换，不让用户为此做选择。
        const previous = editorTarget;
        stashEditorDraft();
        if (openEditor(target, {auto})) announceDraft(previous, `「${docTitle(previous)}」保存失败，草稿已保留`);
        return;
      } else if (!confirmDiscard()) {
        return;
      }
    }
    openEditor(target, {auto});
  } catch (error) {
    if (version === noteSelectVersion) status(error.message);
  }
}

function renderMemoryNotes() {
  const host = $("#notes");
  const keyword = notesSearchInput.value.trim().toLowerCase();
  const filtered = keyword
    ? allMemoryNotes.filter(note => {
      const typeLabel = memoryTypeLabels.get(note.type) || note.type || "";
      return [note.title, note.description, note.type, typeLabel]
        .some(value => (value || "").toLowerCase().includes(keyword));
    })
    : allMemoryNotes;

  const limitActive = !keyword && !memoryNotesExpanded && filtered.length > memoryInitialVisible;
  const visible = limitActive ? filtered.slice(0, memoryInitialVisible) : filtered;
  constitutionRow.closest(".memory-pinned").hidden = Boolean(keyword) && !"个人兴趣宪法".includes(keyword);

  const byType = new Map();
  for (const note of visible) {
    const key = note.type || "other";
    if (!byType.has(key)) byType.set(key, []);
    byType.get(key).push(note);
  }
  const orderedTypes = [...byType.keys()].sort((a, b) => {
    const ia = memoryTypeOrder.indexOf(a);
    const ib = memoryTypeOrder.indexOf(b);
    return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
  });

  const nodes = [];
  for (const type of orderedTypes) {
    const group = element("section", null, "memory-group");
    const header = element("h4", null, "group-header");
    header.append(element("span", memoryTypeLabels.get(type) || type), element("span", String(byType.get(type).length)));
    const list = element("ul", null, "list-group");
    for (const note of byType.get(type)) {
      const li = element("li");
      const button = createButton(null, "list-row memory-note-btn");
      button.dataset.memoryId = note.memory_id;
      button.dataset.draft = String(hasDraft({kind: "note", id: note.memory_id}));
      const dot = element("span", null, "memory-type-dot");
      dot.dataset.tone = type;
      const text = element("span", null, "row-text");
      text.append(element("span", note.title, "row-title"));
      if (note.description) text.append(element("span", note.description, "row-subtitle"));
      button.append(dot, text, icon("chevron-right", "icon row-chevron"));
      button.addEventListener("click", () => selectMemoryNote(note));
      li.append(button);
      list.append(li);
    }
    group.append(header, list);
    nodes.push(group);
  }

  if (!allMemoryNotes.length) {
    const empty = element("div", null, "list-group");
    empty.append(element("p", "暂无长期记忆。反馈与每周反思会逐渐沉淀到这里。", "memory-empty-row"));
    nodes.push(empty);
    notesToggleMore.hidden = true;
  } else if (!filtered.length) {
    const empty = element("div", null, "list-group");
    empty.append(element("p", "没有匹配的长期记忆。", "memory-empty-row"));
    nodes.push(empty);
    notesToggleMore.hidden = true;
  } else if (!keyword && filtered.length > memoryInitialVisible) {
    notesToggleMore.hidden = false;
    notesToggleMore.textContent = memoryNotesExpanded
      ? "只显示前 " + memoryInitialVisible + " 条"
      : `显示全部 ${numberFormat.format(filtered.length)} 条`;
  } else {
    notesToggleMore.hidden = true;
  }
  host.replaceChildren(...nodes);
  markCurrentRow();
  constitutionRow.dataset.draft = String(hasDraft(CONSTITUTION));
}

notesSearchInput.addEventListener("input", () => renderMemoryNotes());
notesToggleMore.addEventListener("click", () => {
  memoryNotesExpanded = !memoryNotesExpanded;
  renderMemoryNotes();
});

noteText.addEventListener("input", () => syncEditorState());
noteText.addEventListener("keydown", event => {
  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "s") {
    event.preventDefault();
    noteForm.requestSubmit();
  }
});
window.addEventListener("beforeunload", event => {
  if (hasUnsavedMemory()) event.preventDefault();
});

/* Weekly channel tier review (inside the memory view) */
let reviewChannels = [];
const tierReview = $("#tier-review");
const tierReviewOverview = $("#channel-tier-overview");
const tierReviewSearch = $("#channel-tier-search");
const tierReviewList = $("#channel-tier-list");
const tierReviewStatus = $("#channel-tier-status");
const tierReviewFilters = [...$("#channel-tier-sources").querySelectorAll("button")];
let tierReviewSource = "";

function displayTierReviewStatus(message) {
  tierReviewStatus.textContent = message;
  tierReviewStatus.hidden = !message;
}

function matchesChannelSearch(row, keyword) {
  return !keyword || (row.channel_name || "").toLowerCase().includes(keyword)
    || (row.channel_id || "").toLowerCase().includes(keyword);
}

function syncTierReviewOverview() {
  const high = reviewChannels.filter(row => row.tier === "high").length;
  tierReviewOverview.textContent = reviewChannels.length
    ? `周度复盘 · ${numberFormat.format(high)} 个高价值 / ${numberFormat.format(reviewChannels.length)} 个群`
    : "周度复盘：高价值群优先提炼";
}

function renderTierReview() {
  const keyword = tierReviewSearch.value.trim().toLowerCase();
  const sections = [];
  for (const [source, label] of chatChannelLabels) {
    if (tierReviewSource && source !== tierReviewSource) continue;
    const rows = reviewChannels.filter(row => row.source === source && matchesChannelSearch(row, keyword));
    if (!rows.length) continue;
    const group = element("section", null, "channel-tier-group");
    const list = element("ul", null, "list-group");
    for (const row of rows) {
      const item = element("li", null, "channel-tier-row");
      const info = element("div", null, "channel-tier-info");
      const name = element("strong", row.channel_name || row.channel_id);
      name.title = `ID：${row.channel_id}`;
      const activity = `近 7 天 ${numberFormat.format(row.recent_7d_count || 0)} 条消息 · ${numberFormat.format(row.recent_7d_topic_count || 0)} 个话题`;
      info.append(name, element("span", activity));
      const actions = element("div", null, "channel-tier-actions");
      const badge = element("span", null, "channel-tier-badge");
      const syncBadge = () => {
        badge.dataset.tier = row.tier;
        badge.textContent = row.tier === "high" ? "★ 高价值" : "普通";
        syncTierReviewOverview();
      };
      syncBadge();
      actions.append(badge, channelTierButton(row, false, syncBadge));
      item.append(info, actions);
      list.append(item);
    }
    group.append(element("h4", label, "group-header"), list);
    sections.push(group);
  }
  tierReviewList.replaceChildren(...sections);
  tierReviewList.hidden = !sections.length;
  displayTierReviewStatus(sections.length ? "" : reviewChannels.length ? "没有匹配的群聊。" : "近 7 天暂无活跃群聊。");
}

async function loadTierReview(version) {
  tierReviewSearch.disabled = true;
  tierReviewFilters.forEach(button => { button.disabled = true; });
  if (!reviewChannels.length) {
    tierReviewList.hidden = true;
    displayTierReviewStatus("正在读取群聊…");
  }
  const current = () => version === memoryLoadVersion && currentView === "memory";
  try {
    const payload = await api("/api/channels/tiers");
    if (!current()) return;
    const channels = new Map((payload.active_channels || []).map(row => [sourceChannelKey(row), row]));
    for (const row of payload.items || []) {
      const key = sourceChannelKey(row);
      if (!channels.has(key)) channels.set(key, row);
    }
    reviewChannels = [...channels.values()];
    syncTierReviewOverview();
    renderTierReview();
  } catch (error) {
    // 分级读取失败不影响宪法与记忆加载（登录失效由 api() 统一处理）。
    if (current()) displayTierReviewStatus(error.message);
  } finally {
    if (current()) {
      tierReviewSearch.disabled = false;
      tierReviewFilters.forEach(button => { button.disabled = false; });
    }
  }
}

for (const button of tierReviewFilters) {
  button.addEventListener("click", () => {
    tierReviewSource = button.dataset.tierSource;
    for (const peer of tierReviewFilters) peer.setAttribute("aria-pressed", String(peer === button));
    renderTierReview();
  });
}
tierReviewSearch.addEventListener("input", renderTierReview);

function resetTierReview() {
  reviewChannels = [];
  tierReviewList.replaceChildren();
  tierReviewList.hidden = true;
  displayTierReviewStatus("");
  syncTierReviewOverview();
}

let memoryLoadVersion = 0;
async function memory(note) {
  const loadVersion = ++memoryLoadVersion;
  const firstLoad = !allMemoryNotes.length;
  syncConstitutionRow();
  loadTierReview(loadVersion);
  // 正在编辑一条没有草稿的笔记时，一并重新读取，拿到其他设备上的修改。
  const openNote = editorTarget?.kind === "note" ? editorTarget : null;
  let index;
  try {
    [, index] = await Promise.all([
      readDocument(CONSTITUTION),
      api("/api/memory/index"),
      openNote ? readDocument(openNote) : null,
      note ? selectMemoryNote(note) : null,
    ]);
  } catch (error) {
    if (loadVersion === memoryLoadVersion) syncConstitutionRow({failed: true});
    throw error;
  }
  if (loadVersion !== memoryLoadVersion || currentView !== "memory" || !signedIn()) return;
  allMemoryNotes = index.notes || [];
  if (firstLoad) memoryNotesExpanded = false;
  $("#notes-count").textContent = `${numberFormat.format(allMemoryNotes.length)} 条`;
  renderMemoryNotes();
  // 只在回包这一刻判断：编辑器为空时才自动选中；干净的编辑器同步为最新正文；有草稿则原样保留。
  if (!editorTarget) {
    if (!note && isDesktop()) selectConstitution({auto: true});
  } else {
    refreshEditorFrom(editorTarget);
  }
}

function saveDocument(target, text) {
  const key = docKey(target);
  const doc = docState(target);
  const manualOnly = doc.wikiText !== null;
  const seq = ++saveSeq;
  const epoch = sessionEpoch;
  doc.pending = {text, seq};
  doc.failed = false;
  doc.revision += 1;
  const isLatest = () => doc.pending?.seq === seq;
  const attached = () => docs.get(key) === doc; // 主动退出会清空文档状态
  // 同一文档串行执行，保证服务端按提交顺序收到、页面按提交顺序处理响应。
  const queued = (saveQueues.get(key) || Promise.resolve()).then(async () => {
    if (epoch !== sessionEpoch) {
      // 会话在发送前就结束了：不再发送。登录过期时把正文留作草稿；主动退出时本地状态已清空。
      if (attached() && isLatest()) {
        doc.pending = null;
        if (isEditing(target)) {
          // 文档正开在编辑器里：用户的最新正文就在编辑框中，标为未保存即可，不另存草稿。
          doc.failed = true;
          syncEditorState();
        } else {
          // 不在编辑器里：保留这份未发出的正文，直到用户保存了更新的版本或明确放弃。
          // （用户若之后提交了更新的版本，这里就不是最新一次，不会走到这里。）
          if (doc.draft == null) doc.draft = text;
          if (sameText(target, doc.draft, doc.confirmed)) {
            doc.draft = null; // 与服务端已确认的正文相同，没有需要再保存的内容
          } else {
            doc.failed = true;
            announceDraft(target, `「${docTitle(target)}」在登录过期前未能保存，草稿已保留`);
          }
          updateDraftIndicators();
        }
      }
      return;
    }
    try {
      let saved = text;
      let wikiText;
      if (target.kind === "constitution") {
        await api("/api/constitution", "PUT", {text});
      } else {
        const body = manualOnly ? {text, manual_only: true} : {text};
        const result = await api("/api/memory/notes/" + encodeURIComponent(target.id), "PUT", body);
        if (doc.meta?.type === "topics") invalidateTopicDetail(target.id);
        if (manualOnly) {
          saved = result?.manual_note ?? text;
          wikiText = result?.wiki_text;
        } else if (typeof result?.text === "string") {
          saved = result.text;
        }
      }
      if (!attached()) return;
      if (typeof wikiText === "string") {
        doc.wikiText = wikiText;
        if (isEditing(target)) renderEditorWiki(wikiText);
      }
      if (isEditing(target) && manualOnly && isLatest() && !sameText(target, text, saved)
          && sameText(target, noteText.value, text)) {
        noteText.value = saved;
      }
      doc.confirmed = saved;
      doc.revision += 1;
      if (!isLatest()) return; // 之后还有更新的版本在排队，由它来收尾；较早的应答不碰草稿
      doc.pending = null;
      if (doc.draft != null && sameText(target, doc.draft, saved)) doc.draft = null;
      updateDraftIndicators();
      if (isEditing(target)) syncEditorState("已保存");
      if (!signedIn()) return; // 在登录页上：数据照常记录，但不弹提示
      if (doc.draft != null) {
        // 保存的是较早的版本，最新修改仍是草稿：如实告知，不说「已保存」。
        announceDraft(target, `「${docTitle(target)}」已保存较早的版本，最新修改仍是草稿`);
      } else if (isEditing(target) && editorIsDirty()) {
        notify(`「${docTitle(target)}」已保存较早的版本，编辑框里的最新修改尚未保存`);
      } else {
        notify(target.kind === "constitution" ? "兴趣宪法已保存" : "记忆已保存");
      }
    } catch (error) {
      if (!attached()) return;
      doc.revision += 1;
      if (!isLatest()) return;
      doc.pending = null;
      if (isEditing(target)) {
        // 正文仍在编辑框里，显示为未保存即可重试。
        doc.failed = true;
        syncEditorState();
        if (signedIn()) status(`保存失败：${error.message}`, {persist: true});
      } else {
        // 已离开该文档：保留失败的正文，直到重试成功或用户主动放弃。
        // 若离开时已转存了更新的草稿（例如登录过期时编辑框里的最新文字），以那份为准。
        if (doc.draft == null) doc.draft = text;
        doc.failed = true;
        updateDraftIndicators();
        announceDraft(target, `「${docTitle(target)}」保存失败，草稿已保留`);
      }
    }
  });
  saveQueues.set(key, queued);
}

async function reopenDocument(target) {
  if (!signedIn()) {
    status("请先登录，登录后可在「记忆」中继续编辑草稿。", {persist: true});
    return;
  }
  const doc = docState(target);
  const hasLocal = doc.draft != null || doc.pending || doc.confirmed !== null;
  // 切到记忆页并在后台刷新，但不等它：本地已有内容就立即打开。
  const loading = currentView !== "memory"
    ? show("memory").catch(error => status(error.message))
    : null;
  if (currentView !== "memory") return; // 用户在确认框里取消了离开
  if (hasLocal && doc.meta) {
    if (target.kind === "constitution") selectConstitution();
    else selectMemoryNote({memory_id: target.id, ...doc.meta});
    return;
  }
  // 本地没有内容才等待加载；期间用户若已选了别的文档，就不再替他切换。
  const selectionAtStart = noteSelectVersion;
  await loading;
  if (currentView !== "memory" || noteSelectVersion !== selectionAtStart) return;
  if (target.kind === "constitution") selectConstitution();
  else selectMemoryNote(allMemoryNotes.find(note => note.memory_id === target.id) || {memory_id: target.id});
}

noteForm.addEventListener("submit", event => {
  event.preventDefault();
  if (!editorIsDirty()) return;
  saveDocument(editorTarget, noteText.value);
  syncEditorState();
});

/* Collect & Refresh */
const collectRefresh = $("#collect-refresh");
collectRefresh.addEventListener("click", async () => {
  collectRefresh.disabled = true;
  collectRefresh.setAttribute("aria-busy", "true");
  status("正在采集并重新生成日报…", {persist: true});
  try {
    const result = await api("/api/collect/refresh", "POST");
    if (result.busy) {
      status("采集或日报正在运行，请稍后重试。");
      return;
    }
    await Promise.all([reports(), loadSources()]);
    status("采集完成，日报已更新");
  } catch (error) {
    status(error.message);
  } finally {
    collectRefresh.disabled = false;
    collectRefresh.removeAttribute("aria-busy");
  }
});

/* Watermarks Health, Collapsible Groups & Local Blacklist */
const watermarkGroupsStorageKey = "radar-watermark-groups-open";
const collapsibleWatermarkSources = new Set(["wechat_group", "qq_group", "wechat_mp", "tg_group", "email"]);
const blacklistableSources = new Set(chatChannelLabels.keys());
const watermarkGroupOrder = ["wechat_group", "qq_group", "wechat_mp", "tg_group", "email"];
const watermarkGroupTitles = new Map([
  ["wechat_group", "微信群"],
  ["qq_group", "QQ 群"],
  ["wechat_mp", "微信公众号"],
  ["tg_group", "Telegram 群/频道"],
  ["email", "邮箱账户"],
]);
const watermarkGroupUnits = new Map([
  ["wechat_group", "个群"],
  ["qq_group", "个群"],
  ["wechat_mp", "个公众号"],
  ["tg_group", "个群/频道"],
  ["email", "个邮箱"],
]);
const watermarkGroupQueries = new Map();
const watermarkGroupFilters = new Map();

function loadOpenWatermarkGroups() {
  try {
    const saved = JSON.parse(localStorage.getItem(watermarkGroupsStorageKey) || "[]");
    return new Set(Array.isArray(saved) ? saved.filter(item => typeof item === "string") : []);
  } catch {
    return new Set();
  }
}

const openWatermarkGroups = loadOpenWatermarkGroups();
function saveOpenWatermarkGroups() {
  try {
    localStorage.setItem(watermarkGroupsStorageKey, JSON.stringify([...openWatermarkGroups]));
  } catch {}
}

const watermarkToggleAllBtn = $("#watermark-toggle-all");
const channelContextMenu = $("#channel-context-menu");
const ctxMenuBadge = $("#ctx-menu-badge");
const ctxMenuTitle = $("#ctx-menu-title");
const ctxMenuSub = $("#ctx-menu-sub");
const ctxMenuBlacklist = $("#ctx-menu-blacklist");
const ctxMenuCopy = $("#ctx-menu-copy");
const ctxMenuTier = $("#ctx-menu-tier");
const ctxMenuTierLabel = $("#ctx-menu-tier-label");
const channelActionSheet = $("#channel-action-sheet");
const actionSheetBadge = $("#action-sheet-badge");
const actionSheetTitle = $("#action-sheet-title");
const actionSheetMeta = $("#action-sheet-meta");
const actionSheetBlacklist = $("#action-sheet-blacklist");
const actionSheetCopy = $("#action-sheet-copy");
const actionSheetTier = $("#action-sheet-tier");
const actionSheetCancel = $("#action-sheet-cancel");

let activeContextRow;
let activeContextTrigger;
let activeSheetRow;
let activeSheetTrigger;
let activeSwipedItem;
let blacklistMutationBusy = false;
let renderedGroupDetails = [];

function isMobileViewport() {
  return window.matchMedia?.("(max-width: 767px)").matches || coarsePointer?.matches || false;
}

function setSwipeActionsEnabled(item, enabled) {
  const actions = item?.querySelector(".watermark-swipe-actions");
  if (!actions) return;
  actions.inert = !enabled;
  if (enabled) actions.removeAttribute("aria-hidden");
  else actions.setAttribute("aria-hidden", "true");
  const button = actions.querySelector(".watermark-swipe-btn");
  if (button) button.tabIndex = enabled ? 0 : -1;
}

function closeSwipeItem(item = activeSwipedItem) {
  if (!item) return;
  item.classList.remove("is-swiped", "is-swiping");
  setSwipeActionsEnabled(item, false);
  const card = item.querySelector(".watermark-card");
  if (card) {
    card.classList.remove("is-swiping");
    card.style.transform = "";
  }
  if (activeSwipedItem === item) activeSwipedItem = undefined;
}

function closeChannelContextMenu(restoreFocus = false) {
  if (!channelContextMenu || channelContextMenu.hidden) return;
  channelContextMenu.hidden = true;
  activeContextTrigger?.setAttribute("aria-expanded", "false");
  if (restoreFocus === true && activeContextTrigger?.isConnected) activeContextTrigger.focus({preventScroll: true});
  activeContextTrigger = undefined;
  activeContextRow = undefined;
}

function closeChannelActionSheet() {
  if (!channelActionSheet?.open) return;
  channelActionSheet.close();
}

function closeChannelMenus() {
  closeChannelContextMenu();
  closeChannelActionSheet();
  closeSwipeItem();
}

function populateChannelDialogMeta(badgeEl, titleEl, metaEl, row) {
  badgeEl.textContent = row.source_label || sourceLabel(row.source);
  if (row.source) badgeEl.dataset.source = row.source;
  else delete badgeEl.dataset.source;
  titleEl.textContent = row.channel_name;
  metaEl.textContent = `ID：${row.channel_id}`;
}

function openChannelContextMenu(row, clientX, clientY, trigger) {
  closeSwipeItem();
  closeChannelActionSheet();
  closeChannelContextMenu();
  activeContextRow = row;
  activeContextTrigger = trigger;
  trigger?.setAttribute("aria-expanded", "true");
  populateChannelDialogMeta(ctxMenuBadge, ctxMenuTitle, ctxMenuSub, row);
  ctxMenuTierLabel.textContent = channelTierAction(row, "群聊");
  channelContextMenu.hidden = false;
  channelContextMenu.style.left = "0px";
  channelContextMenu.style.top = "0px";
  const rect = channelContextMenu.getBoundingClientRect();
  const margin = 8;
  const x = Math.max(margin, Math.min(clientX, window.innerWidth - rect.width - margin));
  const y = Math.max(margin, Math.min(clientY, window.innerHeight - rect.height - margin));
  channelContextMenu.style.left = `${Math.round(x)}px`;
  channelContextMenu.style.top = `${Math.round(y)}px`;
  ctxMenuCopy.focus({preventScroll: true});
}

function openChannelActionSheet(row, trigger) {
  closeSwipeItem();
  closeChannelContextMenu();
  activeSheetRow = row;
  activeSheetTrigger = trigger;
  trigger?.setAttribute("aria-expanded", "true");
  populateChannelDialogMeta(actionSheetBadge, actionSheetTitle, actionSheetMeta, row);
  actionSheetTier.textContent = channelTierAction(row, "群聊");
  if (!channelActionSheet.open) channelActionSheet.showModal();
}

async function copyChannelId(row) {
  if (!row?.channel_id) return;
  try {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(row.channel_id);
      status(`已复制 ID：${row.channel_id}`);
      return;
    }
  } catch {}
  status(`群 ID：${row.channel_id}`, {duration: 5000});
}

async function changeWatermarkTier(row) {
  if (!row) return;
  try {
    const updated = await toggleChannelTier(row);
    if (updated && currentView === "sources") await watermarks({focusChannel: updated});
  } catch (error) {
    status(error.message);
  }
}

async function blacklistChannel(row) {
  if (!row || blacklistMutationBusy) return;
  blacklistMutationBusy = true;
  closeChannelMenus();
  try {
    await api("/api/channels/blacklist", "POST", {
      source: row.source,
      channel_id: row.channel_id,
      channel_name: row.channel_name || "",
    });
    await watermarks();
    status(`已屏蔽「${row.channel_name}」`, {
      duration: 6500,
      actionLabel: "撤销",
      onAction: () => restoreBlacklistedChannel(row),
    });
  } catch (error) {
    status(error.message);
  } finally {
    blacklistMutationBusy = false;
  }
}

async function restoreBlacklistedChannel(row) {
  if (!row || blacklistMutationBusy) return;
  blacklistMutationBusy = true;
  try {
    const params = new URLSearchParams({source: row.source, channel_id: row.channel_id});
    await api(`/api/channels/blacklist?${params.toString()}`, "DELETE");
    await watermarks();
    status(`已恢复「${row.channel_name || row.channel_id}」的采集`);
  } catch (error) {
    status(error.message);
  } finally {
    blacklistMutationBusy = false;
  }
}

ctxMenuBlacklist.addEventListener("click", () => {
  const target = activeContextRow;
  closeChannelContextMenu();
  blacklistChannel(target);
});
ctxMenuCopy.addEventListener("click", () => {
  const target = activeContextRow;
  closeChannelContextMenu(true);
  copyChannelId(target);
});
ctxMenuTier.addEventListener("click", () => {
  const target = activeContextRow;
  closeChannelContextMenu(true);
  changeWatermarkTier(target);
});
channelContextMenu.addEventListener("keydown", event => {
  if (event.key === "Tab") {
    closeChannelContextMenu(true);
    return;
  }
  if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
  event.preventDefault();
  const items = [...channelContextMenu.querySelectorAll(".context-menu-item")];
  const index = items.indexOf(document.activeElement);
  const next = items[(index + (event.key === "ArrowDown" ? 1 : -1) + items.length) % items.length];
  next?.focus();
});
actionSheetBlacklist.addEventListener("click", () => {
  const target = activeSheetRow;
  closeChannelActionSheet();
  blacklistChannel(target);
});
actionSheetTier.addEventListener("click", () => {
  const target = activeSheetRow;
  closeChannelActionSheet();
  changeWatermarkTier(target);
});
actionSheetCopy.addEventListener("click", () => {
  const target = activeSheetRow;
  closeChannelActionSheet();
  copyChannelId(target);
});
actionSheetCancel.addEventListener("click", closeChannelActionSheet);
channelActionSheet.addEventListener("click", event => {
  if (event.target === channelActionSheet) closeChannelActionSheet();
});
channelActionSheet.addEventListener("close", () => {
  activeSheetRow = undefined;
  activeSheetTrigger?.setAttribute("aria-expanded", "false");
  if (activeSheetTrigger?.isConnected) activeSheetTrigger.focus({preventScroll: true});
  activeSheetTrigger = undefined;
});

document.addEventListener("pointerdown", event => {
  if (!channelContextMenu.hidden && !event.target.closest?.("#channel-context-menu")) {
    closeChannelContextMenu();
  }
  if (activeSwipedItem && !activeSwipedItem.contains(event.target)) {
    closeSwipeItem();
  }
});
document.addEventListener("keydown", event => {
  if (event.key === "Escape") {
    closeChannelContextMenu(true);
    closeSwipeItem();
  }
});
window.addEventListener("resize", closeChannelContextMenu);
window.addEventListener("scroll", closeChannelContextMenu, {passive: true});

function attachManageableGestures(swipeItem, card, row, menuBtn) {
  const swipeWidth = 88;
  const openThreshold = 44;
  const maxDrag = 110;
  let tracking = false;
  let axis = null;
  let startX = 0;
  let startY = 0;
  let wasOpen = false;
  let currentOffset = 0;
  let longPressTimer;
  let suppressClickUntil = 0;

  const clearLongPress = () => {
    clearTimeout(longPressTimer);
    longPressTimer = undefined;
  };

  card.addEventListener("contextmenu", event => {
    event.preventDefault();
    if (isMobileViewport() && !event.button) {
      openChannelActionSheet(row, menuBtn);
      return;
    }
    openChannelContextMenu(row, event.clientX, event.clientY, menuBtn);
  });

  card.addEventListener("touchstart", event => {
    if (event.touches.length !== 1 || event.target.closest("button, a, input")) return;
    const touch = event.touches[0];
    tracking = true;
    axis = null;
    startX = touch.clientX;
    startY = touch.clientY;
    wasOpen = swipeItem.classList.contains("is-swiped");
    currentOffset = wasOpen ? -swipeWidth : 0;
    if (activeSwipedItem && activeSwipedItem !== swipeItem) closeSwipeItem();
    clearLongPress();
    if (!wasOpen) {
      longPressTimer = setTimeout(() => {
        longPressTimer = undefined;
        if (!tracking || axis !== null) return;
        tracking = false;
        suppressClickUntil = Date.now() + 400;
        navigator.vibrate?.(12);
        openChannelActionSheet(row, menuBtn);
      }, 480);
    }
  }, {passive: true});

  card.addEventListener("touchmove", event => {
    if (!tracking || event.touches.length !== 1) return;
    const touch = event.touches[0];
    const dx = touch.clientX - startX;
    const dy = touch.clientY - startY;
    if (axis === null) {
      if (Math.hypot(dx, dy) < 8) return;
      clearLongPress();
      if (Math.abs(dy) > Math.abs(dx)) {
        axis = "y";
        tracking = false;
        return;
      }
      axis = "x";
      swipeItem.classList.add("is-swiping");
      card.classList.add("is-swiping");
    }
    if (axis === "x") {
      event.preventDefault();
      const base = wasOpen ? -swipeWidth : 0;
      const raw = base + dx;
      // 超出操作宽度后加入橡皮筋阻尼
      currentOffset = raw < -swipeWidth ? -swipeWidth + (raw + swipeWidth) * 0.3 : Math.min(0, raw);
      currentOffset = Math.max(-maxDrag, currentOffset);
      card.style.transform = `translateX(${currentOffset}px)`;
    }
  }, {passive: false});

  const finishTouch = () => {
    clearLongPress();
    if (!tracking && axis !== "x") return;
    tracking = false;
    if (axis === "x") {
      suppressClickUntil = Date.now() + 350;
      swipeItem.classList.remove("is-swiping");
      card.classList.remove("is-swiping");
      card.style.transform = "";
      if (currentOffset <= -openThreshold) {
        swipeItem.classList.add("is-swiped");
        setSwipeActionsEnabled(swipeItem, true);
        activeSwipedItem = swipeItem;
      } else {
        closeSwipeItem(swipeItem);
      }
    }
    axis = null;
  };

  card.addEventListener("touchend", finishTouch, {passive: true});
  card.addEventListener("touchcancel", finishTouch, {passive: true});
  card.addEventListener("click", event => {
    if (Date.now() < suppressClickUntil) {
      event.preventDefault();
      event.stopPropagation();
      return;
    }
    if (swipeItem.classList.contains("is-swiped") && !event.target.closest("button")) {
      closeSwipeItem(swipeItem);
    }
  });
}

function watermarkState(row) {
  if (row.error) return ["异常", "error"];
  if (row.overdue) return ["超时", "warn"];
  if (row.is_passive_channel && row.recent_24h_count === 0) return ["静默", "neutral"];
  return ["正常", "ok"];
}

function buildWatermarkCard(row) {
  const manageable = blacklistableSources.has(row.source) && !row.is_sync_heartbeat;
  const card = element(manageable ? "div" : "li", null, manageable ? "watermark-card is-manageable" : "watermark-card");

  const glyph = element("span", sourceGlyphs.get(row.source) || "·", "row-icon is-source");
  glyph.dataset.source = row.source || "";
  glyph.setAttribute("aria-hidden", "true");

  const main = element("div", null, "watermark-main");
  const top = element("div", null, "watermark-top");
  const name = element("span", row.channel_name, "watermark-name");
  name.title = row.channel_name;
  top.append(name);

  const meta = element("div", null, "watermark-meta");
  const rel = formatRelativeTime(row.last_success);
  const exact = formatTimeStamp(row.last_success);
  const prefix = row.is_sync_heartbeat ? "最近同步 " : row.is_passive_channel ? "最近入库 " : "";
  const lastSuccess = exact ? rel : prefix ? "暂无记录" : rel;
  const timeNode = element("span", prefix + lastSuccess);
  if (exact) timeNode.title = exact;
  meta.append(timeNode);
  if (row.is_active_feed) meta.append(element("span", "we-mp-rss 主动拉取"));
  if (!row.is_sync_heartbeat && Number.isFinite(row.recent_24h_count)) {
    meta.append(element("span", `24h 入库 ${numberFormat.format(row.recent_24h_count)} 条`));
  }
  if (manageable && row.tier === "high") {
    const tierBadge = element("span", "★ 高价值", "channel-tier-badge");
    tierBadge.dataset.tier = "high";
    top.append(tierBadge);
  }
  main.append(top, meta);
  if (row.error) main.append(element("p", row.error, "watermark-error"));

  const [stateText, stateClass] = watermarkState(row);
  const topRight = element("div", null, "watermark-top-right");
  if (stateClass !== "ok") topRight.append(element("span", stateText, `status-pill ${stateClass}`));
  let menuBtn;
  if (manageable) {
    menuBtn = createButton(null, "watermark-menu-btn");
    menuBtn.append(icon("ellipsis"));
    menuBtn.dataset.channelKey = sourceChannelKey(row);
    menuBtn.setAttribute("aria-label", `管理 ${row.channel_name || row.channel_id}`);
    menuBtn.setAttribute("aria-haspopup", isMobileViewport() ? "dialog" : "menu");
    menuBtn.setAttribute("aria-expanded", "false");
    menuBtn.title = "更多操作";
    menuBtn.addEventListener("click", event => {
      event.stopPropagation();
      if (isMobileViewport()) {
        openChannelActionSheet(row, menuBtn);
      } else {
        const rect = menuBtn.getBoundingClientRect();
        openChannelContextMenu(row, rect.right - 230, rect.bottom + 6, menuBtn);
      }
    });
    topRight.append(menuBtn);
  }
  card.append(glyph, main, topRight);

  if (!manageable) return card;

  const swipeItem = element("li", null, "watermark-swipe-item");
  const swipeActions = element("div", null, "watermark-swipe-actions");
  const swipeBtn = createButton("屏蔽", "watermark-swipe-btn");
  swipeBtn.setAttribute("aria-label", `将 ${row.channel_name} 加入黑名单`);
  // 该按钮被卡片遮住，仅在左滑露出后才可聚焦与触发；键盘用户使用 ⋯ 菜单。
  swipeBtn.tabIndex = -1;
  swipeActions.setAttribute("aria-hidden", "true");
  swipeActions.inert = true;
  swipeBtn.addEventListener("click", event => {
    event.stopPropagation();
    if (!swipeItem.classList.contains("is-swiped")) return;
    blacklistChannel(row);
  });
  swipeActions.append(swipeBtn);
  swipeItem.append(swipeActions, card);
  attachManageableGestures(swipeItem, card, row, menuBtn);
  return swipeItem;
}

function updateToggleAllButton() {
  if (renderedGroupDetails.length < 2) {
    watermarkToggleAllBtn.hidden = true;
    return;
  }
  watermarkToggleAllBtn.hidden = false;
  const allOpen = renderedGroupDetails.every(details => details.open);
  watermarkToggleAllBtn.textContent = allOpen ? "全部折叠" : "全部展开";
}

watermarkToggleAllBtn.addEventListener("click", () => {
  if (!renderedGroupDetails.length) return;
  const shouldOpen = !renderedGroupDetails.every(details => details.open);
  for (const details of renderedGroupDetails) {
    details.open = shouldOpen;
    const key = details.dataset.source;
    if (key) {
      if (shouldOpen) openWatermarkGroups.add(key);
      else openWatermarkGroups.delete(key);
    }
  }
  saveOpenWatermarkGroups();
  updateToggleAllButton();
});

function watermarkPriority(row) {
  if (row.is_sync_heartbeat) return 0;
  if (row.is_active_feed) return 1;
  return row.error || row.overdue ? 2 : 3;
}

function buildWatermarkGroup(source, sourceRows, blacklistedCount) {
  const details = element("details", null, "watermark-group");
  details.dataset.source = source;
  details.open = openWatermarkGroups.has(source);

  const summary = element("summary", null, "watermark-group-summary");
  const glyph = element("span", sourceGlyphs.get(source) || "·", "row-icon is-source");
  glyph.dataset.source = source;
  glyph.setAttribute("aria-hidden", "true");
  const groupTitle = watermarkGroupTitles.get(source) || sourceLabel(source);
  const unit = watermarkGroupUnits.get(source) || "个通道";
  const heartbeatRows = sourceRows.filter(row => row.is_sync_heartbeat);
  const channelRows = sourceRows.filter(row => !row.is_sync_heartbeat);
  const channelCount = channelRows.length;

  const textWrap = element("div", null, "row-text");
  const titleWrap = element("div", null, "watermark-group-title");
  titleWrap.append(element("span", groupTitle));

  let errorCount = 0;
  let warnCount = 0;
  let total24h = 0;
  for (const row of sourceRows) {
    if (row.error) errorCount += 1;
    else if (row.overdue) warnCount += 1;
    if (Number.isFinite(row.recent_24h_count)) total24h += row.recent_24h_count;
  }
  const summaryMeta = element("div", null, "watermark-group-summary-meta");
  summaryMeta.append(element("span", `${numberFormat.format(channelCount)} ${unit}`));
  if (blacklistedCount > 0) summaryMeta.append(element("span", `已屏蔽 ${numberFormat.format(blacklistedCount)}`));
  if (heartbeatRows.length) {
    const hb = heartbeatRows[0];
    const hbRel = formatRelativeTime(hb.last_success);
    const hbExact = formatTimeStamp(hb.last_success);
    const hbLabel = hb.error ? "MacBook 同步异常" : hb.overdue ? "MacBook 同步超时" : `MacBook ${hbRel}`;
    const hbClass = hb.error ? "watermark-sync-meta is-error" : hb.overdue ? "watermark-sync-meta is-warn" : "watermark-sync-meta";
    const hbNode = element("span", hbLabel, hbClass);
    hbNode.title = hb.error
      ? hb.error
      : hbExact ? `MacBook 离线同步 · 最近成功 ${hbExact}` : "MacBook 离线同步 · 暂无记录";
    summaryMeta.append(hbNode);
  }
  summaryMeta.append(element("span", `24h ${numberFormat.format(total24h)} 条`));
  textWrap.append(titleWrap, summaryMeta);

  const statusWrap = element("div", null, "watermark-group-status");
  if (errorCount || warnCount) {
    const issues = [errorCount && `${errorCount} 异常`, warnCount && `${warnCount} 超时`].filter(Boolean).join(" · ");
    statusWrap.append(element("span", issues, `status-pill ${errorCount ? "error" : "warn"}`));
  } else {
    statusWrap.append(element("span", "正常", "status-pill ok"));
  }
  statusWrap.append(icon("chevron-right", "icon watermark-group-chevron"));
  summary.append(glyph, textWrap, statusWrap);

  const body = element("div", null, "watermark-group-body");
  for (const hb of heartbeatRows) {
    if (hb.error) body.append(element("p", `MacBook 同步异常：${hb.error}`, "watermark-sync-alert"));
  }
  const showSearch = channelRows.length > 5;
  const showHint = blacklistableSources.has(source) && channelCount > 0;
  const grid = element("ul", null, "watermark-grid");
  const sortedRows = [...channelRows].sort((a, b) => watermarkPriority(a) - watermarkPriority(b));

  const renderFiltered = () => {
    const keyword = (watermarkGroupQueries.get(source) || "").trim().toLowerCase();
    const filter = watermarkGroupFilters.get(source) || "";
    const filtered = sortedRows.filter(row => matchesChannelSearch(row, keyword)
      && (!filter || (filter === "high" ? row.tier === "high" : watermarkState(row)[1] === filter)));
    if (!filtered.length) {
      grid.replaceChildren(element("li", "没有匹配的群聊或通道。", "watermark-empty"));
      return;
    }
    grid.replaceChildren(...filtered.map(buildWatermarkCard));
  };

  if (showSearch || showHint) {
    const toolbar = element("div", null, "watermark-group-toolbar");
    if (showSearch) {
      const input = element("input", null, "watermark-filter-input");
      input.type = "search";
      input.placeholder = `搜索${groupTitle}名称或 ID`;
      input.setAttribute("aria-label", `筛选${groupTitle}`);
      input.value = watermarkGroupQueries.get(source) || "";
      input.addEventListener("input", () => {
        watermarkGroupQueries.set(source, input.value);
        renderFiltered();
      });
      toolbar.append(input);
    }
    if (showHint) {
      const filter = element("select", null, "watermark-status-filter");
      filter.setAttribute("aria-label", `按等级或状态筛选${groupTitle}`);
      for (const [value, label] of [["", "全部通道"], ["high", "只看高价值"], ["ok", "正常"],
        ["neutral", "静默"], ["warn", "超时"], ["error", "异常"]]) {
        const option = element("option", label);
        option.value = value;
        filter.append(option);
      }
      filter.value = watermarkGroupFilters.get(source) || "";
      filter.addEventListener("change", () => {
        watermarkGroupFilters.set(source, filter.value);
        renderFiltered();
      });
      toolbar.append(filter, element("span",
        isMobileViewport() ? "点 ⋯ 或长按可调整分级或屏蔽，左滑快速屏蔽" : "点 ⋯ 或右键可调整分级或屏蔽",
        "watermark-hint"));
    }
    body.append(toolbar);
  }

  if (channelRows.length) {
    renderFiltered();
    body.append(grid);
  } else {
    body.append(element("p", "暂无已同步的群聊明细。", "watermark-hint"));
  }
  if (channelRows.length > 8) {
    const collapseBtn = createButton(`收起「${groupTitle}」`, "watermark-group-collapse");
    collapseBtn.addEventListener("click", () => {
      details.open = false;
      details.scrollIntoView({block: "nearest", behavior: "smooth"});
    });
    body.append(collapseBtn);
  }
  details.append(summary, body);
  details.addEventListener("toggle", () => {
    if (details.open) openWatermarkGroups.add(source);
    else openWatermarkGroups.delete(source);
    saveOpenWatermarkGroups();
    updateToggleAllButton();
  });
  return details;
}

function renderBlacklistDrawer(items) {
  const group = $("#sources-group-blacklist");
  const host = $("#channel-blacklist-host");
  if (!items.length) {
    group.hidden = true;
    host.hidden = true;
    host.replaceChildren();
    return;
  }
  group.hidden = false;
  host.hidden = false;
  host.classList.add("list-group");
  const rows = items.map(entry => {
    const li = element("div", null, "blacklist-row");
    const glyph = element("span", sourceGlyphs.get(entry.source) || "·", "row-icon is-source");
    glyph.dataset.source = entry.source || "";
    glyph.setAttribute("aria-hidden", "true");
    const info = element("div", null, "blacklist-row-info");
    const title = element("span", entry.channel_name || entry.channel_id, "blacklist-row-title");
    title.title = entry.channel_name || entry.channel_id;
    const exact = formatTimeStamp(entry.created_at);
    const metaText = [entry.source_label || sourceLabel(entry.source), `ID ${entry.channel_id}`, exact ? `屏蔽于 ${exact}` : ""]
      .filter(Boolean).join(" · ");
    info.append(title, element("span", metaText, "blacklist-row-meta"));
    const restoreBtn = createButton("恢复", "blacklist-restore-btn");
    restoreBtn.setAttribute("aria-label", `恢复采集 ${entry.channel_name || entry.channel_id}`);
    restoreBtn.addEventListener("click", () => restoreBlacklistedChannel(entry));
    li.append(glyph, info, restoreBtn);
    return li;
  });
  host.replaceChildren(...rows);
}

function setRowValue(node, text, state) {
  node.textContent = text;
  node.dataset.state = state;
}

async function watermarks({focusChannel} = {}) {
  const container = $("#watermarks");
  const summaryValue = $("#health-summary");
  closeChannelMenus();
  const [rows, blacklistPayload] = await Promise.all([
    api("/api/watermarks"),
    api("/api/channels/blacklist").catch(() => ({items: []})),
  ]);
  const blacklisted = Array.isArray(blacklistPayload?.items) ? blacklistPayload.items : [];
  const blacklistCounts = new Map();
  for (const entry of blacklisted) {
    blacklistCounts.set(entry.source, (blacklistCounts.get(entry.source) || 0) + 1);
  }

  let errorCount = 0;
  let warnCount = 0;
  const bySource = new Map();
  for (const row of rows) {
    if (row.error) errorCount += 1;
    else if (row.overdue) warnCount += 1;
    const bucket = bySource.get(row.source) || [];
    bucket.push(row);
    bySource.set(row.source, bucket);
  }

  const flatRows = [];
  const groupedSources = [];
  for (const [source, sourceRows] of bySource) {
    if (collapsibleWatermarkSources.has(source) || sourceRows.length > 4) {
      groupedSources.push(source);
    } else {
      flatRows.push(...sourceRows);
    }
  }
  groupedSources.sort((a, b) => {
    const ia = watermarkGroupOrder.indexOf(a);
    const ib = watermarkGroupOrder.indexOf(b);
    if (ia !== -1 || ib !== -1) return (ia === -1 ? 999 : ia) - (ib === -1 ? 999 : ib);
    return a.localeCompare(b);
  });

  const nodes = [];
  if (flatRows.length) {
    const flatSection = element("div", null, "watermark-section");
    const flatGrid = element("ul", null, "list-group watermark-grid");
    flatGrid.append(...flatRows.map(buildWatermarkCard));
    flatSection.append(flatGrid);
    nodes.push(flatSection);
  }
  renderedGroupDetails = groupedSources.map(source =>
    buildWatermarkGroup(source, bySource.get(source) || [], blacklistCounts.get(source) || 0));
  if (renderedGroupDetails.length) {
    const groupSection = element("div", null, "watermark-section");
    const groupStack = element("div", null, "list-group watermark-group-stack");
    groupStack.append(...renderedGroupDetails);
    groupSection.append(groupStack);
    nodes.push(groupSection);
  }

  if (!nodes.length) {
    const emptyGrid = element("ul", null, "list-group watermark-grid");
    const msg = blacklisted.length ? "当前所有已入库通道均已在本地黑名单中。" : "采集尚未运行。";
    emptyGrid.append(element("li", msg, "watermark-empty"));
    nodes.push(emptyGrid);
  }
  container.replaceChildren(...nodes);
  updateToggleAllButton();
  renderBlacklistDrawer(blacklisted);
  if (focusChannel && currentView === "sources") {
    const key = sourceChannelKey(focusChannel);
    const button = [...container.querySelectorAll("[data-channel-key]")].find(node => node.dataset.channelKey === key);
    const filter = renderedGroupDetails.find(node => node.dataset.source === focusChannel.source)?.querySelector("select");
    (button || filter)?.focus({preventScroll: true});
  }

  const blacklistSuffix = blacklisted.length ? ` · 屏蔽 ${numberFormat.format(blacklisted.length)}` : "";
  if (!rows.length) {
    setRowValue(summaryValue, blacklisted.length ? `无活跃通道${blacklistSuffix}` : "尚未运行", "neutral");
  } else if (errorCount || warnCount) {
    const issues = [errorCount && `${errorCount} 异常`, warnCount && `${warnCount} 超时`].filter(Boolean).join(" · ");
    setRowValue(summaryValue, `${issues}`, errorCount ? "error" : "warn");
    summaryValue.title = `${numberFormat.format(rows.length)} 个通道${blacklistSuffix}`;
  } else {
    setRowValue(summaryValue, `${numberFormat.format(rows.length)} 个通道正常`, "ok");
    summaryValue.title = blacklistSuffix.replace(/^ · /, "");
  }
}

async function refreshPushStatus() {
  const value = $("#push-status");
  const subscribeBtn = $("#subscribe");
  const testBtn = $("#push-test");
  const resubBtn = $("#resubscribe");
  const showSubscribed = subscribed => {
    subscribeBtn.hidden = subscribed;
    testBtn.hidden = !subscribed;
    resubBtn.hidden = !subscribed;
  };
  if (!("serviceWorker" in navigator) || !("PushManager" in window) || !("Notification" in window)) {
    setRowValue(value, "需添加到主屏幕", "neutral");
    showSubscribed(false);
    return;
  }
  if (Notification.permission === "denied") {
    setRowValue(value, "通知权限已拒绝", "warn");
    showSubscribed(false);
    return;
  }
  try {
    await ensureServiceWorker();
    const reg = await navigator.serviceWorker.ready;
    const sub = await reg.pushManager.getSubscription();
    setRowValue(value, sub ? "已开启" : "未开启", sub ? "ok" : "neutral");
    showSubscribed(Boolean(sub));
  } catch {
    setRowValue(value, "状态未知", "neutral");
    showSubscribed(false);
  }
}

async function loadSources() {
  await Promise.all([
    watermarks().catch(error => {
      renderedGroupDetails = [];
      updateToggleAllButton();
      $("#sources-group-blacklist").hidden = true;
      $("#channel-blacklist-host").hidden = true;
      setRowValue($("#health-summary"), "加载失败", "error");
      const grid = element("ul", null, "list-group watermark-grid");
      grid.append(element("li", error.message, "watermark-empty"));
      $("#watermarks").replaceChildren(grid);
    }),
    refreshPushStatus(),
  ]);
}

/* A-class transactional mail (separate from the daily reports) */
let emailActionsShowResolved = false;
let emailActionsLoadVersion = 0;
const mailActionsList = $("#mail-actions-list");
const mailActionsCount = $("#mail-actions-count");
const mailActionsToggle = $("#mail-actions-toggle");

function updateEmailActionsBadge(count) {
  const total = Number.isFinite(count) ? Math.max(0, count) : 0;
  for (const badge of document.querySelectorAll("[data-mail-actions-badge]")) {
    badge.textContent = total > 99 ? "99+" : String(total);
    badge.hidden = total === 0;
  }
  for (const tab of document.querySelectorAll('[data-view="mail-actions"]')) {
    const label = total ? `事务邮件，${total} 封待处理` : "事务邮件";
    tab.setAttribute("aria-label", label);
  }
}

async function refreshEmailActionsBadge() {
  const data = await api("/api/email/actions?limit=1");
  if (signedIn()) updateEmailActionsBadge(data.pending_count);
}

function renderEmailActionCard(item, onChanged) {
  const ev = reportEvent(item);
  const card = renderEvent(ev, proxyImages(ev.images));
  const resolved = Boolean(ev.email_meta?.resolved);
  card.classList.add("mail-action-card");
  card.classList.toggle("is-resolved", resolved);
  const resolveBtn = createButton(resolved ? "恢复待处理" : "标记已处理", "mail-action-resolve-btn");
  resolveBtn.dataset.resolved = String(resolved);
  resolveBtn.addEventListener("click", async () => {
    resolveBtn.disabled = true;
    try {
      await api(`/api/email/actions/${encodeURIComponent(ev.memory_id)}/resolve`, "POST", {resolved: !resolved});
      notify(resolved ? "已恢复为待处理" : "已标记为已处理");
      await onChanged();
    } catch (error) {
      status(error.message);
      if (resolveBtn.isConnected) resolveBtn.disabled = false;
    }
  });
  const actionsRow = card.querySelector(".event-actions");
  (actionsRow || card).append(resolveBtn);
  return card;
}

async function loadEmailActions() {
  const loadVersion = ++emailActionsLoadVersion;
  const showResolved = emailActionsShowResolved;
  if (!mailActionsList.childElementCount) {
    mailActionsList.replaceChildren(element("p", "正在读取事务邮件…", "report-note"));
  }
  const data = await api(`/api/email/actions?include_resolved=${showResolved ? "true" : "false"}`);
  if (loadVersion !== emailActionsLoadVersion || currentView !== "mail-actions") return;
  const pending = data.pending_count || 0;
  const resolvedCount = data.resolved_count || 0;
  updateEmailActionsBadge(pending);
  mailActionsCount.textContent = `待处理 ${numberFormat.format(pending)} 封`;
  mailActionsCount.className = `status-pill ${pending ? "warn" : "ok"}`;
  mailActionsToggle.hidden = !(resolvedCount > 0 || showResolved);
  mailActionsToggle.textContent = showResolved ? "仅看未处理" : `显示已处理（${numberFormat.format(resolvedCount)}）`;
  mailActionsToggle.setAttribute("aria-pressed", String(showResolved));

  const items = data.items || [];
  if (!items.length) {
    const empty = element("div", null, "report-overview");
    empty.append(element("p", showResolved ? "暂无 A 类事务邮件记录。" : "暂无待处理的 A 类事务邮件。", "report-note"));
    mailActionsList.replaceChildren(empty);
    return;
  }
  const reload = () => loadEmailActions().catch(error => status(error.message));
  mailActionsList.replaceChildren(...items.map(item => renderEmailActionCard(item, reload)));
}

mailActionsToggle.addEventListener("click", () => {
  emailActionsShowResolved = !emailActionsShowResolved;
  loadEmailActions().catch(error => status(error.message));
});

/* Independent Undercurrent Tab (群聊异动与暗流) */
let undercurrentLoadVersion = 0;
const undercurrentList = $("#undercurrent-list");
const undercurrentCount = $("#undercurrent-count");
const undercurrentDriftPill = $("#undercurrent-drift-pill");
const undercurrentGuidanceForm = $("#undercurrent-guidance-form");
const undercurrentGuidanceText = $("#undercurrent-guidance-text");
const undercurrentGuidanceSave = $("#undercurrent-guidance-save");

const UNDERCURRENT_LABELS = {
  POLICY_INDUSTRY: ["政策/规则", "policy"],
  LOCAL_BREAKING: ["本地突发", "breaking"],
  RUMOR_INTEL: ["暗流/爆料", "rumor"],
  GROUP_CONFLICT: ["群内冲突", "conflict"],
};

function updateUndercurrentBadge(count) {
  const total = Number.isFinite(count) ? Math.max(0, count) : 0;
  for (const badge of document.querySelectorAll("[data-undercurrent-badge]")) {
    badge.textContent = total > 99 ? "99+" : String(total);
    badge.hidden = total === 0;
  }
  for (const tab of document.querySelectorAll('[data-view="undercurrent"]')) {
    tab.setAttribute("aria-label", total ? `群聊异动，${total} 条发现` : "群聊异动");
  }
}

async function refreshUndercurrentBadge() {
  const data = await api("/api/undercurrent?limit=1");
  if (signedIn()) updateUndercurrentBadge(data.count || 0);
}

function renderUndercurrentCard(finding) {
  const card = element("article", null, "event undercurrent-card");
  const head = element("div", null, "event-header");
  const metaRow = element("div", null, "event-meta");
  const srcBadge = element("span", finding.source_label || sourceLabel(finding.source), "source-badge");
  if (finding.source) srcBadge.dataset.source = finding.source;
  metaRow.append(srcBadge);
  if (finding.channel_name) metaRow.append(element("span", finding.channel_name, "event-channel"));

  const [lblText, lblCls] = UNDERCURRENT_LABELS[finding.label] || [finding.label || "异动", "conflict"];
  metaRow.append(element("span", lblText, `uc-label-badge ${lblCls}`));
  if (finding.features?.probe_e?.length) {
    metaRow.append(element("span", `跨群热传(${finding.features.probe_e.length})`, "uc-label-badge rumor"));
  }
  if (finding.features?.fermenting) {
    metaRow.append(element("span", "持续发酵", "uc-label-badge policy"));
  }
  if (finding.created_at) {
    const rel = formatFeedTime(finding.created_at);
    if (rel) metaRow.append(element("span", rel, "event-time"));
  }

  const title = element("h3", finding.key_claim || finding.summary, "event-title");
  head.append(metaRow, title);
  card.append(head);
  if (finding.summary && finding.summary !== finding.key_claim) {
    card.append(element("p", finding.summary, "event-summary"));
  }

  const footer = element("div", null, "event-actions");
  const curate = element("div", null, "event-curate");
  const openBtn = createButton("原始群聊", "btn-tinted btn-small");
  openBtn.addEventListener("click", () => {
    openReader({
      memory_id: finding.memory_id,
      title: finding.key_claim,
      source: finding.source,
      source_label: finding.source_label,
      channel_name: finding.channel_name,
      timestamp: finding.created_at,
      _isUndercurrent: true,
    }, openBtn);
  });

  const noteBar = element("form", null, "feedback-note-bar");
  noteBar.hidden = !(finding.note || "").trim();
  const noteInput = element("input");
  noteInput.type = "text";
  noteInput.placeholder = "写下针对该条异动的偏好批注…";
  noteInput.enterKeyHint = "done";
  noteInput.setAttribute("aria-label", "异动批注");
  noteInput.value = finding.note || "";
  const noteSave = element("button", "保存", "primary");
  noteSave.type = "submit";
  noteBar.append(noteInput, noteSave);

  const noteToggle = createButton(null, "note-toggle-btn");
  noteToggle.append(icon("pencil"));
  const syncNoteBtn = () => {
    const hasNote = Boolean((finding.note || "").trim());
    noteToggle.dataset.hasNote = String(hasNote);
    noteToggle.setAttribute("aria-label", hasNote ? "已批注" : "批注");
    noteToggle.title = hasNote ? "已批注" : "批注";
  };
  syncNoteBtn();
  noteToggle.setAttribute("aria-expanded", String(!noteBar.hidden));
  noteToggle.addEventListener("click", () => {
    const opening = noteBar.hidden;
    noteBar.hidden = !opening;
    noteToggle.setAttribute("aria-expanded", String(opening));
    if (opening) noteInput.focus();
  });

  const voteButtons = [];
  const syncVotes = (disabled = false) => {
    voteButtons.forEach((btn, idx) => {
      btn.setAttribute("aria-pressed", String((idx === 0 ? 1 : -1) === finding.vote));
      btn.disabled = disabled;
    });
    noteSave.disabled = disabled;
    syncNoteBtn();
  };

  async function submitUcFeedback(voteVal) {
    const submittedNote = noteInput.value;
    syncVotes(true);
    try {
      const saved = await api(`/api/undercurrent/${encodeURIComponent(finding.memory_id)}/feedback`, "POST", {
        vote: voteVal,
        note: submittedNote,
      });
      finding.vote = saved.vote;
      finding.note = saved.note || "";
      if (signedIn()) {
        notify((finding.note || "").trim()
          ? "暗流反馈与批注已保存，将校准后续筛选"
          : (voteVal === 1 ? "已标记多关注此类异动" : "已降低此类异动优先级"));
      }
    } catch (error) {
      status(error.message);
    } finally {
      syncVotes(false);
    }
  }

  for (const [vote, glyph, label] of [[1, "thumbs-up", "多关注"], [-1, "thumbs-down", "降低频率"]]) {
    const button = createButton(null, "vote-btn");
    button.append(icon(glyph));
    button.setAttribute("aria-label", label);
    button.title = label;
    button.setAttribute("aria-pressed", String(vote === finding.vote));
    button.addEventListener("click", () => submitUcFeedback(vote));
    voteButtons.push(button);
  }
  noteBar.addEventListener("submit", e => {
    e.preventDefault();
    if (!noteInput.value.trim() && finding.vote !== 1 && finding.vote !== -1) {
      status("请输入批注内容，或直接点赞 / 点踩。");
      noteInput.focus();
      return;
    }
    submitUcFeedback(finding.vote === -1 ? -1 : 1);
  });

  curate.append(...voteButtons, noteToggle);
  footer.append(openBtn, curate);
  card.append(footer, noteBar);
  return card;
}

async function loadUndercurrent() {
  const loadVersion = ++undercurrentLoadVersion;
  if (!undercurrentList.childElementCount) {
    undercurrentList.replaceChildren(element("p", "正在读取群聊异动…", "report-note"));
  }
  const data = await api("/api/undercurrent?limit=40");
  if (loadVersion !== undercurrentLoadVersion || currentView !== "undercurrent") return;
  const items = data.findings || [];
  updateUndercurrentBadge(data.count || items.length);
  undercurrentCount.textContent = `近期精选 ${numberFormat.format(items.length)} 条`;
  undercurrentCount.className = `status-pill ${items.length ? "ok" : "neutral"}`;
  undercurrentDriftPill.hidden = !data.drift_frozen;
  if (document.activeElement !== undercurrentGuidanceText) {
    undercurrentGuidanceText.value = data.guidance_text || "";
  }
  if (!items.length) {
    const empty = element("div", null, "report-overview");
    empty.append(element("p", "暂无已筛选的群聊异动与暗流条目，将在早晚报汇总时自动更新。", "report-note"));
    undercurrentList.replaceChildren(empty);
    return;
  }
  undercurrentList.replaceChildren(...items.map(renderUndercurrentCard));
}

undercurrentGuidanceForm?.addEventListener("submit", async e => {
  e.preventDefault();
  undercurrentGuidanceSave.disabled = true;
  try {
    await api("/api/undercurrent/guidance", "PUT", {text: undercurrentGuidanceText.value});
    if (signedIn()) notify("暗流筛选规则已保存，将在下一轮生效");
  } catch (error) {
    status(error.message);
  } finally {
    undercurrentGuidanceSave.disabled = false;
  }
});

/* Navigation, nav bar & scroll edge appearance */
let currentView = "reports";
const viewTitles = {"mail-actions": "事务邮件", undercurrent: "群聊异动", memory: "记忆", sources: "采集与设置"};

function updateNavTitle() {
  let title = viewTitles[currentView] || "日报";
  if (currentView === "reports" && latestReports.length) {
    title = editionShortLabel(latestReports[activeReportIndex]);
  }
  $("#navbar-title").textContent = title;
  document.title = currentView === "reports" ? `${title} · 信息雷达` : `${title} · 信息雷达`;
}

let scrollFrame = 0;
function updateScrollState() {
  scrollFrame = 0;
  const view = $("#" + currentView);
  if (!view || $("#content").hidden) return;
  const navBottom = $("#navbar").getBoundingClientRect().bottom;
  const title = [...view.querySelectorAll(".large-title")].find(node => node.offsetParent !== null);
  const scrolled = title ? title.getBoundingClientRect().bottom < navBottom + 2 : window.scrollY > 4;
  document.body.classList.toggle("is-scrolled", scrolled);
  const filters = view.querySelector(".report-filters");
  if (filters && !filters.hidden) {
    filters.classList.toggle("is-stuck", window.scrollY > 0 && filters.getBoundingClientRect().top <= navBottom + 0.5);
  }
}
window.addEventListener("scroll", () => {
  if (!scrollFrame) scrollFrame = requestAnimationFrame(updateScrollState);
}, {passive: true});
window.addEventListener("resize", () => {
  if (!scrollFrame) scrollFrame = requestAnimationFrame(updateScrollState);
});

async function show(view, {note} = {}) {
  if (view !== currentView && currentView === "memory") {
    if (!confirmDiscard()) return;
    // 已确认放弃：真正清掉草稿状态，避免之后刷新页面仍提示未保存。
    resetMemoryEditor();
  }
  const sameView = view === currentView && !$("#content").hidden;
  currentView = view;
  if (view !== "sources") closeChannelMenus();
  if (view !== "memory") {
    $("#memory").classList.remove("is-editing");
    document.body.classList.remove("memory-editing");
  }
  for (const tab of document.querySelectorAll("[data-view]")) {
    tab.setAttribute("aria-pressed", String(tab.dataset.view === view));
  }
  for (const panelId of ["reports", "mail-actions", "undercurrent", "memory", "sources"]) {
    $("#" + panelId).hidden = panelId !== view;
  }
  $("#sidebar-reports").hidden = view !== "reports";
  reloadButton.hidden = view !== "reports";
  updateNavTitle();
  if (!sameView) window.scrollTo(0, 0);
  updateScrollState();
  await {reports, "mail-actions": loadEmailActions, undercurrent: loadUndercurrent, memory: () => memory(note), sources: loadSources}[view]();
  updateScrollState();
}

// 退出或登录失效时清掉上一会话的事务邮件与群聊分级数据。
function clearSessionViews() {
  emailActionsLoadVersion += 1;
  emailActionsShowResolved = false;
  mailActionsList.replaceChildren();
  mailActionsCount.textContent = "";
  mailActionsToggle.hidden = true;
  updateEmailActionsBadge(0);
  undercurrentLoadVersion += 1;
  undercurrentList.replaceChildren();
  undercurrentCount.textContent = "";
  undercurrentDriftPill.hidden = true;
  updateUndercurrentBadge(0);
  resetTierReview();
}

function showLogin() {
  $("#login").hidden = false;
  $("#content").hidden = true;
  document.body.classList.remove("is-scrolled", "memory-editing");
}

function storedDraftsMessage(withDraft) {
  return withDraft.length === 1
    ? `「${docTitle(withDraft[0].target)}」有未保存的草稿`
    : `有 ${withDraft.length} 份记忆草稿尚未保存`;
}

function announceStoredDrafts() {
  const withDraft = draftsInStore();
  if (!withDraft.length) return false;
  showDraftToast(storedDraftsMessage(withDraft), "stored", withDraft[0].target);
  return true;
}

async function load() {
  // 登录前后的切换不能让编辑器里残留内容触发「放弃修改」确认，先转存为草稿。
  stashEditorDraft();
  resetMemoryEditor();
  try {
    await show("reports");
    $("#login").hidden = true;
    $("#content").hidden = false;
    $("#logout-group").hidden = tailnetAuth;
    updateScrollState();
    status("");
    announceStoredDrafts();
    refreshEmailActionsBadge().catch(() => {});
    refreshUndercurrentBadge().catch(() => {});
  } catch (error) {
    clearReports();
    stashEditorDraft();
    resetMemoryEditor();
    if (error.status === 401) {
      showLogin();
      $("#token").focus({preventScroll: true});
      status("");
      return;
    }
    // 不是鉴权问题（网络中断、服务暂时出错）：保留主界面，日报处给出重试，
    // 草稿仍可从「记忆」或提示里的「返回编辑」找回，不必刷新页面。
    $("#login").hidden = true;
    $("#content").hidden = false;
    $("#logout-group").hidden = tailnetAuth;
    renderReportsError(error);
    updateScrollState();
    if (!announceStoredDrafts()) {
      status(`日报加载失败：${error.message}`, {persist: true, actionLabel: "重试", onAction: retryReports});
    }
    refreshEmailActionsBadge().catch(() => {});
    refreshUndercurrentBadge().catch(() => {});
  }
}

function renderReportsError(error) {
  const head = element("div", null, "large-title-block");
  head.append(element("h2", "日报", "large-title"), element("p", "暂时无法加载日报。", "large-subtitle"));
  const card = element("div", null, "report-overview report-error");
  const retry = createButton("重试", "btn-tinted");
  retry.addEventListener("click", retryReports);
  card.append(element("p", error.message || "加载失败，请检查网络连接。", "report-note"), retry);
  $("#reports").replaceChildren(head, card);
  $("#sidebar-reports").replaceChildren();
}

async function retryReports() {
  try {
    if (!(await reports())) return; // 被后续请求取代，由那一次来收尾
    if (!announceStoredDrafts()) status("");
  } catch (error) {
    if (error.status === 401 || !signedIn()) return; // 交给登录流程
    renderReportsError(error);
    if (!announceStoredDrafts()) {
      status(`日报加载失败：${error.message}`, {persist: true, actionLabel: "重试", onAction: retryReports});
    }
  }
}

$("#login").addEventListener("submit", async event => {
  event.preventDefault();
  const submit = event.currentTarget.querySelector("button[type=submit]");
  submit.disabled = true;
  try {
    await api("/api/auth/login", "POST", {token: $("#token").value});
    $("#token").value = "";
    $("#token").blur();
    await load();
  } catch (error) {
    status(error.message);
  } finally {
    submit.disabled = false;
  }
});

$("#logout").addEventListener("click", async () => {
  if (hasUnsavedMemory() && !window.confirm("有未保存或正在保存的记忆，退出后将丢失。确定退出吗？")) return;
  try {
    await api("/api/auth/logout", "POST");
  } catch (error) {
    if (error.status !== 401 && error.status !== 403) {
      status("退出未确认，请检查连接并重试。");
      return;
    }
  }
  clearReports();
  clearSessionViews();
  resetMemoryEditor();
  sessionEpoch += 1; // 作废旧会话里尚未发出的保存
  docs.clear();
  await load();
});

document.querySelectorAll("[data-view]").forEach(button =>
  button.addEventListener("click", () => {
    const sameView = button.dataset.view === currentView && !$("#content").hidden;
    // 手机上编辑记忆时再次轻点「记忆」：返回列表（有草稿会先确认），与 iOS 导航栈一致。
    if (sameView && currentView === "memory" && $("#memory").classList.contains("is-editing")) {
      closeEditor();
      return;
    }
    // 再次轻点当前标签：回到顶部（iOS 行为）
    if (sameView && window.scrollY > 0) {
      window.scrollTo({top: 0, behavior: "smooth"});
      return;
    }
    show(button.dataset.view).catch(error => status(error.message));
  }));

/* Hide the tab bar while the on-screen keyboard is up */
document.addEventListener("focusin", event => {
  if (coarsePointer?.matches && event.target.matches?.("input:not([type=button]):not([type=submit]), textarea")) {
    document.body.classList.add("keyboard-open");
  }
});
document.addEventListener("focusout", () => document.body.classList.remove("keyboard-open"));

/* Web Push */
function decodeKey(key) {
  const data = atob(key.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - key.length % 4) % 4));
  return Uint8Array.from(data, char => char.charCodeAt(0));
}

let swRegistrationPromise;
function ensureServiceWorker() {
  if (!("serviceWorker" in navigator)) return null;
  swRegistrationPromise ||= navigator.serviceWorker.register("/sw.js").catch(error => {
    swRegistrationPromise = null;
    throw error;
  });
  return swRegistrationPromise;
}

async function subscribe(replace) {
  if (!("serviceWorker" in navigator) || !("PushManager" in window) || !("Notification" in window)) {
    status("请在支持 Web Push 的浏览器中打开。iPhone 需先添加到主屏幕。");
    return;
  }
  try {
    if (await Notification.requestPermission() !== "granted") {
      status("通知权限未开启。");
      await refreshPushStatus();
      return;
    }
    const {key} = await api("/api/push/vapid-public-key");
    if (!key) {
      status("服务端尚未配置推送公钥。");
      return;
    }
    await ensureServiceWorker();
    const registration = await navigator.serviceWorker.ready;
    let sub = await registration.pushManager.getSubscription();
    if (sub && replace) {
      await sub.unsubscribe();
      sub = null;
    }
    sub ||= await registration.pushManager.subscribe({userVisibleOnly: true, applicationServerKey: decodeKey(key)});
    await api("/api/push/subscribe", "POST", sub.toJSON());
    status("推送已开启");
    await refreshPushStatus();
  } catch (error) { status(error.message); }
}

$("#subscribe").addEventListener("click", () => subscribe(false));
$("#resubscribe").addEventListener("click", () => subscribe(true));
$("#push-test").addEventListener("click", async () => {
  try {
    const response = await api("/api/push/test", "POST");
    status(response.delivered ? "测试推送已发送" : "没有可用的推送订阅");
  } catch (error) { status(error.message); }
});
if ("serviceWorker" in navigator) ensureServiceWorker().catch(() => {});
load();
