const $ = selector => document.querySelector(selector);
let tailnetAuth = false;

let statusTimer;
function status(text, {persist = false, duration = 3600, actionLabel, onAction} = {}) {
  clearTimeout(statusTimer);
  const node = $("#status");
  node.replaceChildren();
  if (!text) return;
  node.append(element("span", text, "status-text"));
  if (actionLabel && typeof onAction === "function") {
    const action = createButton(actionLabel, "status-action");
    action.addEventListener("click", event => {
      event.stopPropagation();
      status("");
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
const themeLabels = new Map([["auto", "主题：自动"], ["light", "主题：浅色"], ["dark", "主题：深色"]]);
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
  $("#theme-toggle").textContent = themeLabels.get(chosen);
  const isDark = chosen === "dark" || (chosen === "auto" && darkMedia?.matches);
  $("#theme-meta")?.setAttribute("content", isDark ? "#0b110f" : "#f6f5f1");
  try { localStorage.setItem(themeStorageKey, chosen); } catch {}
}

$("#theme-toggle").addEventListener("click", () => {
  const next = themeOrder[(themeOrder.indexOf(currentThemeMode) + 1) % themeOrder.length];
  applyTheme(next);
});
darkMedia?.addEventListener?.("change", () => {
  if (currentThemeMode === "auto") applyTheme("auto");
});
applyTheme(currentThemeMode);

let handlingUnauthorized = false;
function handleSessionExpired() {
  if (handlingUnauthorized) return;
  handlingUnauthorized = true;
  closeChannelMenus();
  clearReports();
  selectedNote = undefined;
  allMemoryNotes = [];
  memoryNotesExpanded = false;
  $("#notes-search").value = "";
  $("#notes-search").hidden = true;
  $("#notes-toggle-more").hidden = true;
  $("#note-form").hidden = true;
  $("#note-empty").hidden = false;
  $("#note-text").value = "";
  $("#login").hidden = false;
  $("#content").hidden = true;
  $("#desktop-nav").hidden = true;
  $("#logout").hidden = true;
  updateEmailActionsBadge(0);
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

const sourceLabels = new Map([
  ["bilibili", "B站"], ["coolapk", "酷安"], ["xiaoheihe", "小黑盒"],
  ["wechat_mp", "公众号"], ["wechat_group", "微信"], ["qq_group", "QQ"],
  ["tg_group", "TG"], ["xiaohongshu", "小红书"], ["email", "邮件"], ["manual", "我的投喂"],
]);
const sourceIcons = new Map([
  ["bilibili", "📺"], ["coolapk", "📱"], ["xiaoheihe", "🎮"], ["wechat_mp", "📰"], ["manual", "📌"],
]);
const chatChannelLabels = new Map([
  ["wechat_group", "微信群"], ["qq_group", "QQ 群"], ["tg_group", "TG 群／频道"],
]);
const memoryTypeLabels = new Map([
  ["feedbacks", "反馈偏好"], ["entities", "实体记忆"], ["preferences", "偏好规则"], ["notes", "长期笔记"],
]);
const sourceLabel = source => sourceLabels.get(source) || source || "其他来源";
const numberFormat = new Intl.NumberFormat("zh-CN");
const pad = value => String(value).padStart(2, "0");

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
  }
  if (summary.channel_count > 1) {
    coverage.append(element("span", `整合 ${summary.channel_count} 个来源`, "consolidation-badge"));
  }
  return coverage;
}

function syncReportTierBadge(badge, event) {
  const high = event.channel_tier === "high";
  badge.textContent = high ? "★ 高价值群" : event.normal_breakout ? "破格精选" : "普通群";
  badge.dataset.tier = high ? "high" : event.normal_breakout ? "breakout" : "normal";
}

function renderMeta(entry, video) {
  const bar = element("div", null, "event-meta");
  const badgeSource = entry.highlighted ? "manual" : entry.source;
  const badgeText = entry.highlighted ? sourceLabel("manual") : (entry.source_label || sourceLabel(entry.source));
  const badge = element("span", badgeText, "source-badge");
  if (badgeSource) badge.dataset.source = badgeSource;
  bar.append(badge, renderSourceCoverage(entry, badgeSource));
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
    bar.append(element("span", urgent ? "⚡ 需处理" : "📌 事务邮件", `email-badge ${urgent ? "action" : "notice"}`));
    if (emailMeta.deadline) {
      bar.append(element("span", `截止 ${emailMeta.deadline}`, "email-badge deadline"));
    }
  } else if (emailMeta?.category === "B") {
    bar.append(element("span", "📰 订阅资讯", "email-badge newsletter"));
  }
  const bucket = entry.discovery_bucket || entry.extra?.discovery_bucket;
  if (bucket === "serendipity") {
    bar.append(element("span", "🎲 破茧探索", "discovery-badge serendipity"));
  } else if (bucket === "follow_core") {
    bar.append(element("span", "⭐ 核心关注", "discovery-badge core"));
  } else if (bucket === "follow_longtail") {
    bar.append(element("span", "🌱 长尾唤醒", "discovery-badge longtail"));
  }
  if (entry.channel_name) bar.append(element("span", entry.channel_name));
  if (entry.author && entry.author !== entry.channel_name) bar.append(element("span", entry.author));
  const stamp = formatTimeStamp(entry.timestamp);
  if (stamp) {
    const time = element("time", stamp);
    time.dateTime = entry.timestamp;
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
  $("#lightbox-counter").textContent = `${lightboxIndex + 1} / ${lightboxImages.length}`;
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
  if (event.target === lightbox) lightbox.close();
});
lightbox.addEventListener("keydown", event => {
  if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
  event.preventDefault();
  moveLightbox(event.key === "ArrowLeft" ? -1 : 1);
});
lightbox.addEventListener("close", () => {
  if (lightbox.open) return;
  lightboxImages = [];
  lightboxImage.removeAttribute("src");
  lightboxImage.alt = "";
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
  if (Number.isInteger(image.width) && image.width > 0 && Number.isInteger(image.height) && image.height > 0) {
    thumbnail.width = image.width;
    thumbnail.height = image.height;
  }
  const retryBadge = element("span", "图片加载失败 · 点击重试", "image-retry");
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
  button.addEventListener("click", () => {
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
      button.append(element("span", `+${images.length - 4} 图`, "media-overlay"));
    }
    grid.append(button);
  }
  return grid;
}

/* Reader Slide-Over / Bottom Sheet */
const readerDialog = $("#reader-dialog");
const readerTitle = $("#reader-title");
const readerMeta = $("#reader-meta");
const readerHeaderMeta = $("#reader-header-meta");
const readerBody = $("#reader-body");
const readerExternalLink = $("#reader-external-link");
const readerScroll = $("#reader-scroll");
const eventDetailCache = new Map();
let readerTrigger;
let activeReaderId;
let readerSequence = 0;
let readerRequest;

async function fetchEventDetail(id, signal) {
  const cached = eventDetailCache.get(id);
  if (cached) return cached;
  const detail = await api("/api/events/" + encodeURIComponent(id), "GET", undefined, signal);
  eventDetailCache.set(id, detail);
  return detail;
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
      fold.append(element("summary", `展开完整视频字幕（共 ${numberFormat.format(subtitleText.length)} 字）`));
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
    const prose = renderProse(item.content, index === 0 ? eventTitle : "");
    if (prose) section.append(prose);

    const images = itemImages[index];
    const imageTextLines = new Set();
    if (images.length) {
      const figures = element("div", null, "detail-images");
      for (const [position, image] of images.entries()) {
        if (video && image.role === "cover" && items.length === 1 && position === 0) {
          // Keep video cover clickable in detail only if no inline images, or show compactly
        }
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

async function openReader(event, trigger) {
  const token = ++readerSequence;
  readerRequest?.abort();
  const request = new AbortController();
  readerRequest = request;
  readerTrigger = trigger;
  activeReaderId = event.memory_id;
  readerTitle.textContent = event.title || "详情";
  const badge = element("span", event.source_label || sourceLabel(event.source), "source-badge");
  if (event.source) badge.dataset.source = event.source;
  readerHeaderMeta.replaceChildren(badge);
  if (event.channel_name) readerHeaderMeta.append(element("span", event.channel_name));
  readerMeta.replaceChildren(renderMeta(event, event.video_meta));

  const primary = isHttpUrl(event.primary_url)
    ? event.primary_url
    : (event.sources || []).find(s => isHttpUrl(s.url))?.url;
  if (isHttpUrl(primary)) {
    readerExternalLink.href = primary;
    readerExternalLink.textContent = event.video_meta ? "去 B 站看视频 ↗" : "查看原文 ↗";
    readerExternalLink.hidden = false;
  } else {
    readerExternalLink.hidden = true;
    readerExternalLink.removeAttribute("href");
  }

  const loading = element("p", "正在加载全文…", "detail-status");
  loading.setAttribute("role", "status");
  readerBody.replaceChildren(loading);
  if (!readerDialog.open) readerDialog.showModal();
  readerScroll.scrollTop = 0;

  try {
    const detail = await fetchEventDetail(event.memory_id, request.signal);
    if (request.signal.aborted || token !== readerSequence || !readerDialog.open) return;
    readerBody.replaceChildren(renderEventDetail(detail, event.title));
  } catch (error) {
    if (request.signal.aborted || token !== readerSequence || !readerDialog.open) return;
    loading.textContent = error.status === 404 ? "这条信息的全文暂不可用。" : error.message;
    const retry = createButton("重试", "expand-button");
    retry.addEventListener("click", () => openReader(event, trigger));
    readerBody.replaceChildren(loading, retry);
  } finally {
    if (readerRequest === request) readerRequest = undefined;
  }
}

$("#reader-close").addEventListener("click", () => readerDialog.close());
$("#reader-footer-close").addEventListener("click", () => readerDialog.close());
readerDialog.addEventListener("click", event => {
  if (event.target === readerDialog) readerDialog.close();
});
readerDialog.addEventListener("close", () => {
  if (readerDialog.open) return;
  readerRequest?.abort();
  readerRequest = undefined;
  activeReaderId = undefined;
  const target = readerTrigger?.isConnected
    ? readerTrigger
    : ($(".expand-button") || $("#reports") || $("main"));
  readerTrigger = undefined;
  target?.focus({preventScroll: true});
});

/* Event Card Actions & Feedback */
const feedbackState = new Map();
const pendingChannelTiers = new Set();

function channelTierAction(row, suffix = "群") {
  return row.tier === "high" ? `设为普通${suffix}` : `设为高价值${suffix}`;
}

async function toggleChannelTier(row) {
  const key = sourceChannelKey(row);
  if (pendingChannelTiers.has(key)) return;
  pendingChannelTiers.add(key);
  try {
    const updated = await api("/api/channels/tiers", "PUT", {
      source: row.source,
      channel_id: row.channel_id,
      channel_name: row.channel_name || "",
      tier: row.tier === "high" ? "normal" : "high",
    });
    updateReportChannelTier(updated);
    status(`「${updated.channel_name || updated.channel_id}」已设为${updated.tier === "high" ? "高价值群聊" : "普通群聊"}。`);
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
}

function channelTierButton(row, showChannelName = false, onChange) {
  const button = createButton(null, "ghost-pill channel-tier-button");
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
        onChange?.();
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
  noteInput.placeholder = "写下批注，回车或点击保存…";
  noteInput.setAttribute("aria-label", "批注");
  noteInput.value = currentNote;
  const noteSave = element("button", "保存批注", "primary");
  noteSave.type = "submit";
  noteBar.append(noteInput, noteSave);

  const noteToggle = hasFullContent
    ? createButton(currentNote ? "✎ 已批注" : "✎ 批注", "note-toggle-btn")
    : null;
  if (noteToggle) {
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
  function syncDisabled(disabled) {
    for (const peer of [...voteButtons, noteSave]) peer.disabled = disabled;
  }

  async function submitFeedback(voteValue) {
    const existing = feedbackState.get(event.memory_id);
    if (existing?.pending) return;
    const submittedNote = noteInput.value;
    feedbackState.set(event.memory_id, {
      vote: existing ? existing.vote : event.vote,
      note: existing ? existing.note : (event.note || ""),
      pending: true,
    });
    syncDisabled(true);
    try {
      await api("/api/feedback", "POST", {event_id: event.memory_id, vote: voteValue, note: submittedNote});
      event.vote = voteValue;
      event.note = submittedNote;
      feedbackState.set(event.memory_id, {vote: voteValue, note: submittedNote, pending: false});
      voteButtons.forEach((peer, index) => {
        const peerVote = index === 0 ? 1 : -1;
        peer.setAttribute("aria-pressed", String(peerVote === voteValue));
      });
      const hasNote = Boolean(submittedNote.trim());
      if (noteToggle) {
        noteToggle.dataset.hasNote = String(hasNote);
        noteToggle.textContent = hasNote ? "✎ 已批注" : "✎ 批注";
      }
      status(hasNote ? "反馈与批注已保存。" : "反馈已保存。");
    } catch (error) {
      feedbackState.set(event.memory_id, {
        vote: existing ? existing.vote : event.vote,
        note: existing ? existing.note : (event.note || ""),
        pending: false,
      });
      status(error.message);
    } finally {
      syncDisabled(false);
    }
  }

  if (hasFullContent) {
    for (const [vote, icon, label] of [[1, "👍", "多关注"], [-1, "👎", "降低频率"]]) {
      const button = createButton(icon, "vote-btn");
      button.setAttribute("aria-label", label);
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
      status("请输入批注内容，或直接点击 👍 / 👎。");
      noteInput.focus();
      return;
    }
    submitFeedback(activeVote === -1 ? -1 : 1);
  });

  if (storedState?.pending) syncDisabled(true);

  curate.append(...voteButtons);
  if (noteToggle) curate.append(noteToggle);
  for (const channel of event.chat_channels || []) {
    curate.append(channelTierButton(channel, event.chat_channels.length > 1));
  }

  footer.append(actions, curate);
  wrapper.append(footer);
  if (hasFullContent) wrapper.append(noteBar);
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

function renderEvent(event, images, mediaOptions) {
  const card = element("article", null, "event-card");
  const video = event.video_meta;
  const title = element("h3", null, "event-title");
  const titleLink = externalLink(event.title, event.primary_url);
  if (titleLink) title.append(titleLink);
  else title.textContent = event.title;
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
  const points = textList(event.key_points, "key-points");
  if (points.childElementCount) copy.append(points);
  if (media) preview.append(media);
  if (copy.childElementCount) preview.append(copy);
  if (media && video && copy.childElementCount) preview.classList.add("has-cover");
  if (preview.childElementCount) card.append(preview);

  card.append(renderEventFooter(event, video));
  return card;
}

/* Reports View (Single Active Edition + Dual-Column Rail on Desktop) */
let latestReports = [];
let activeReportIndex = 0;

function updateReportChannelTier(updated) {
  const key = sourceChannelKey(updated);
  const active = latestReports[activeReportIndex];
  const affected = new Map();
  for (const report of latestReports) {
    for (const event of report.content?.events || []) {
      const channel = event.chat_channels?.find(row => sourceChannelKey(row) === key);
      if (!channel) continue;
      channel.tier = updated.tier;
      event.channel_tier = event.chat_channels.some(row => row.tier === "high") ? "high" : "normal";
      if (report === active) affected.set(event.memory_id, {event, channel});
    }
  }
  for (const card of $("#reports").querySelectorAll("[data-report-event-id]")) {
    const match = affected.get(card.dataset.reportEventId);
    if (!match) continue;
    const {event, channel} = match;
    syncReportTierBadge(card.querySelector(".report-tier-badge"), event);
    for (const button of card.querySelectorAll("[data-channel-tier-key]")) {
      if (button.dataset.channelTierKey === key) syncChannelTierButton(button, channel);
    }
  }
}

function editionShortLabel(row) {
  const day = (row.day || "").slice(5) || row.day;
  const ed = row.edition === "am" ? "早报" : row.edition === "pm" ? "晚报" : (row.content?.headline || "");
  return `${day} ${ed}`.trim();
}

function renderOverview(row, content, groups, jumpToSource) {
  const overview = element("section", null, "report-overview");
  const top = element("div", null, "overview-top");
  const heading = element("div", null, "overview-heading");
  const allEvents = content.events || [];
  const highlightedCount = allEvents.filter(event => event.highlighted).length;
  const regularCount = allEvents.length - highlightedCount;
  const countLabel = highlightedCount
    ? `主报 ${numberFormat.format(regularCount)} 条 · 投喂 ${numberFormat.format(highlightedCount)} 条`
    : `共 ${numberFormat.format(allEvents.length)} 条`;
  heading.append(
    element("h2", `${row.day} ${content.headline}`),
    element("span", countLabel, "count-chip"),
  );
  top.append(heading);
  if (content.llm_enabled === false) {
    top.append(element("span", "本地规则摘要模式", "status-pill neutral"));
  }
  overview.append(top);

  const highlights = textList(content.overview?.highlights, "overview-highlights");
  overview.append(highlights.childElementCount ? highlights : element("p", "暂无要点摘要。", "report-note"));
  if (content.overview?.email_digest_note) {
    overview.append(element("p", content.overview.email_digest_note, "report-note"));
  }

  if (groups.size) {
    const drawer = element("details", null, "overview-drawer");
    const summaryText = [...groups.values()]
      .map(g => `${g.label} ${g.overview?.count ?? g.events.length}`)
      .join(" · ");
    drawer.append(element("summary", `各来源速览（${summaryText}）`));
    const grid = element("div", null, "source-overviews");
    for (const group of groups.values()) {
      const info = group.overview;
      const button = createButton(null, "source-overview");
      const cardHeading = element("span", null, "source-overview-heading");
      cardHeading.append(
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
      "提示：配置 MAGPIE_API_KEY 可开启 LLM 深度综合与封面解读。",
      "report-note llm-note"));
  }
  return overview;
}

function renderActiveReport(focusTarget) {
  const container = $("#reports");
  const badge = $("#active-edition-badge");
  if (!latestReports.length) {
    badge.hidden = true;
    const panel = element("div", null, "panel");
    panel.append(element("p", "暂无日报。", "report-empty"));
    container.replaceChildren(panel);
    return;
  }

  activeReportIndex = Math.max(0, Math.min(activeReportIndex, latestReports.length - 1));
  const row = latestReports[activeReportIndex];
  const content = row.content;
  badge.textContent = editionShortLabel(row);
  badge.hidden = currentView !== "reports";

  const groups = new Map();
  for (const info of content.overview?.by_source || []) {
    groups.set(info.source, {source: info.source, label: info.label || sourceLabel(info.source), overview: info, events: []});
  }
  const events = content.events || [];
  for (const rawEvent of events) {
    const event = reportEvent(rawEvent);
    const bucket = event.highlighted ? "manual" : event.source;
    const bucketLabel = event.highlighted ? sourceLabel("manual") : event.source_label;
    if (!groups.has(bucket)) groups.set(bucket, {source: bucket, label: bucketLabel, events: []});
    groups.get(bucket).events.push(event);
  }

  const workspace = element("div", null, "reports-workspace");
  const rail = element("aside", null, "reports-rail");
  rail.setAttribute("aria-label", "期刊与来源目录");
  const main = element("div", null, "reports-main");

  /* Mobile Edition Strip */
  const editionStrip = element("div", null, "edition-strip");
  editionStrip.setAttribute("role", "group");
  editionStrip.setAttribute("aria-label", "切换期刊");

  /* Desktop Rail Edition Card */
  const railEditionCard = element("section", null, "rail-card");
  railEditionCard.append(element("h3", "近期日报"));
  const railEditionList = element("div", null, "rail-list");

  let nextStripFocus;
  let nextRailFocus;

  latestReports.forEach((rep, idx) => {
    const label = editionShortLabel(rep);
    const count = (rep.content?.events || []).length;
    const stripBtn = createButton(label, "edition-chip");
    stripBtn.setAttribute("aria-pressed", String(idx === activeReportIndex));
    stripBtn.addEventListener("click", () => {
      activeReportIndex = idx;
      renderActiveReport("strip");
      window.scrollTo({top: 0, behavior: "smooth"});
    });
    if (idx === activeReportIndex) nextStripFocus = stripBtn;
    editionStrip.append(stripBtn);

    const railBtn = createButton(null, "rail-btn");
    railBtn.setAttribute("aria-pressed", String(idx === activeReportIndex));
    railBtn.append(element("span", label), element("span", String(count), "rail-count"));
    railBtn.addEventListener("click", () => {
      activeReportIndex = idx;
      renderActiveReport("rail");
      window.scrollTo({top: 0, behavior: "smooth"});
    });
    if (idx === activeReportIndex) nextRailFocus = railBtn;
    railEditionList.append(railBtn);
  });
  railEditionCard.append(railEditionList);

  /* Sticky Mobile Source Filter Bar & Desktop Rail Source Card */
  const filters = element("div", null, "report-filters");
  const sourceBar = element("div", null, "source-filters");
  sourceBar.setAttribute("role", "group");
  sourceBar.setAttribute("aria-label", "按来源筛选");
  const channelBar = element("div", null, "channel-filters");
  channelBar.setAttribute("role", "group");
  channelBar.setAttribute("aria-label", "按频道筛选");
  filters.append(sourceBar, channelBar);
  filters.hidden = !groups.size;

  const railSourceCard = element("section", null, "rail-card");
  railSourceCard.append(element("h3", "按来源筛选"));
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
    for (const group of groups.values()) {
      group.section.hidden = !group.events.length || Boolean(selectedGroup && group !== selectedGroup);
      if (selectedGroup === group || tabIndex === 1) {
        group.section.open = true;
      }
      group.cards.forEach(card => { card.hidden = false; });
    }
    empty.hidden = selectedGroup ? Boolean(selectedGroup.events.length) : Boolean(events.length);
    empty.textContent = selectedGroup ? "该来源暂无条目。" : "暂无新条目。";

    channelBar.replaceChildren();
    railChannelList.replaceChildren();
    const showChannels = Boolean(selectedGroup && selectedGroup.channels.size > 1);
    channelBar.hidden = !showChannels;
    railChannelList.hidden = !showChannels;
    if (!showChannels) return;

    const channelNames = [null, ...selectedGroup.channels];
    const mobileChannelBtns = [];
    const railChannelBtns = [];

    function selectChannel(chIdx, name) {
      syncPressed(mobileChannelBtns, chIdx);
      syncPressed(railChannelBtns, chIdx);
      selectedGroup.cards.forEach((card, index) => {
        card.hidden = name !== null && selectedGroup.events[index].channel_name !== name;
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

  function addSourceOption(label, countText, group, className = "filter-pill") {
    const idx = sourceTabButtons.length;
    const mBtn = createButton(countText ? `${label} (${countText})` : label, className);
    mBtn.setAttribute("aria-pressed", "false");
    mBtn.addEventListener("click", () => selectSource(idx, group));
    sourceTabButtons.push(mBtn);
    sourceBar.append(mBtn);

    const rBtn = createButton(null, "rail-btn");
    rBtn.setAttribute("aria-pressed", "false");
    rBtn.append(element("span", label));
    if (countText) rBtn.append(element("span", countText, "rail-count"));
    rBtn.addEventListener("click", () => selectSource(idx, group));
    railSourceButtons.push(rBtn);
    railSourceList.append(rBtn);
    return idx;
  }

  addSourceOption("按来源分组", "", null, "filter-pill grouped-filter");
  addSourceOption("全部展开", String(events.length), null);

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
      if (event.chat_channels?.length) card.dataset.reportEventId = event.memory_id;
      return card;
    });

    const summary = element("summary", null, "source-section-summary");
    const heading = element("span", null, "source-section-title");
    const icon = sourceIcons.get(source);
    if (icon) {
      const symbol = element("span", icon, "source-icon");
      symbol.setAttribute("aria-hidden", "true");
      heading.append(symbol);
    }
    heading.append(element("span", `${group.label} · ${countStr} 条`));
    const toggleLabel = element("span", "", "source-section-toggle");
    toggleLabel.setAttribute("aria-hidden", "true");
    summary.append(heading, toggleLabel);

    const cardsWrap = element("div", null, "source-section-cards");
    cardsWrap.append(...group.cards);
    if (group.cards.length >= 5) {
      const collapseBtn = createButton(`收起「${group.label}」▴`, "ghost-pill source-section-collapse");
      collapseBtn.addEventListener("click", () => {
        group.section.open = false;
        group.section.scrollIntoView({block: "nearest", behavior: "smooth"});
      });
      cardsWrap.append(collapseBtn);
    }
    group.section.append(summary, cardsWrap);
    sections.append(group.section);
  }

  selectSource(0, null);
  const overview = renderOverview(row, content, groups, group => {
    selectSource(group.tabIndex, group);
    if (window.innerWidth < 1040) {
      filters.scrollIntoView({block: "start", behavior: "smooth"});
    } else {
      sections.scrollIntoView({block: "start", behavior: "smooth"});
    }
  });

  rail.append(railEditionCard, railSourceCard);
  main.append(editionStrip, overview, filters, empty, sections);
  workspace.append(rail, main);
  container.replaceChildren(workspace);
  if (focusTarget === "strip") nextStripFocus?.focus({preventScroll: true});
  else if (focusTarget === "rail") nextRailFocus?.focus({preventScroll: true});
}

let reportsRequestVersion = 0;
async function reports() {
  const version = ++reportsRequestVersion;
  const data = await api("/api/reports/latest");
  if (version !== reportsRequestVersion) return;
  latestReports = data;
  renderActiveReport();
}

function clearReports() {
  reportsRequestVersion += 1;
  eventDetailCache.clear();
  feedbackState.clear();
  latestReports = [];
  activeReportIndex = 0;
  if (lightbox.open) lightbox.close();
  if (readerDialog.open) readerDialog.close();
  $("#active-edition-badge").hidden = true;
  $("#reports").replaceChildren();
}

/* Memory View */
let selectedNote;
let noteSelectVersion = 0;
let allMemoryNotes = [];
let memoryNotesExpanded = false;
const memoryInitialVisible = 6;
const notesSearchInput = $("#notes-search");
const notesToggleMore = $("#notes-toggle-more");

async function selectMemoryNote(note, button, {auto = false} = {}) {
  const version = ++noteSelectVersion;
  try {
    const data = await api("/api/memory/notes/" + encodeURIComponent(note.memory_id));
    if (version !== noteSelectVersion || currentView !== "memory") return;
    selectedNote = note.memory_id;
    for (const peer of $("#notes").querySelectorAll(".memory-note-btn")) {
      if (peer === button) peer.setAttribute("aria-current", "true");
      else peer.removeAttribute("aria-current");
    }
    const badge = $("#note-type-badge");
    const typeLabel = memoryTypeLabels.get(data.type || note.type) || data.type || note.type || "";
    badge.textContent = typeLabel;
    badge.hidden = !typeLabel;
    $("#note-title").textContent = data.title;
    $("#note-text").value = data.text;
    $("#note-empty").hidden = true;
    $("#note-form").hidden = false;
    if (!auto && window.innerWidth < 860) {
      $("#note-form").scrollIntoView({behavior: "smooth", block: "nearest"});
    }
  } catch (error) {
    if (version === noteSelectVersion) status(error.message);
  }
}

$("#note-close").addEventListener("click", () => {
  noteSelectVersion += 1;
  selectedNote = undefined;
  $("#note-form").hidden = true;
  $("#note-empty").hidden = false;
  for (const peer of $("#notes").querySelectorAll(".memory-note-btn")) {
    peer.removeAttribute("aria-current");
  }
});

async function renderMemoryNotes({autoSelectDesktop = false} = {}) {
  const list = $("#notes");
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

  list.replaceChildren();
  const buttons = [];
  for (const note of visible) {
    const li = element("li");
    const button = createButton(null, "memory-note-btn");
    if (note.memory_id === selectedNote) button.setAttribute("aria-current", "true");
    button.append(element("span", note.title, "memory-note-title"));
    const metaParts = [memoryTypeLabels.get(note.type) || note.type, note.description].filter(Boolean);
    if (metaParts.length) {
      button.append(element("span", metaParts.join(" · "), "memory-note-meta"));
    }
    button.addEventListener("click", () => selectMemoryNote(note, button));
    buttons.push({note, button});
    li.append(button);
    list.append(li);
  }

  if (!allMemoryNotes.length) {
    list.append(element("li", "暂无长期记忆。", "panel"));
    notesToggleMore.hidden = true;
  } else if (!filtered.length) {
    list.append(element("li", "没有匹配的长期记忆。", "panel"));
    notesToggleMore.hidden = true;
  } else if (!keyword && filtered.length > memoryInitialVisible) {
    notesToggleMore.hidden = false;
    notesToggleMore.textContent = memoryNotesExpanded
      ? `收起至前 ${memoryInitialVisible} 条 ▴`
      : `展开全部 ${numberFormat.format(filtered.length)} 条记忆 ▾`;
  } else {
    notesToggleMore.hidden = true;
  }

  if (autoSelectDesktop && buttons.length && window.innerWidth >= 860) {
    await selectMemoryNote(buttons[0].note, buttons[0].button, {auto: true});
  }
}

notesSearchInput.addEventListener("input", () => {
  renderMemoryNotes();
});

notesToggleMore.addEventListener("click", () => {
  memoryNotesExpanded = !memoryNotesExpanded;
  renderMemoryNotes();
});

let memoryLoadVersion = 0;
let reviewChannels = [];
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

function renderTierReview() {
  const keyword = tierReviewSearch.value.trim().toLowerCase();
  const sections = [];
  for (const [source, label] of chatChannelLabels) {
    if (tierReviewSource && source !== tierReviewSource) continue;
    const rows = reviewChannels.filter(row => row.source === source && matchesChannelSearch(row, keyword));
    if (!rows.length) continue;
    const group = element("div", null, "channel-tier-group");
    const list = element("ul");
    for (const row of rows) {
      const item = element("li", null, "channel-tier-row");
      const info = element("div", null, "channel-tier-info");
      const activity = `近 7 天 ${numberFormat.format(row.recent_7d_count || 0)} 条消息 · ${numberFormat.format(row.recent_7d_topic_count || 0)} 个话题`;
      info.append(element("strong", row.channel_name || row.channel_id), element("span", activity));
      const actions = element("div", null, "channel-tier-actions");
      const badge = element("span", null, "channel-tier-badge");
      const syncBadge = () => {
        badge.dataset.tier = row.tier;
        badge.textContent = row.tier === "high" ? "★ 高价值" : "普通";
      };
      syncBadge();
      actions.append(badge, channelTierButton(row, false, syncBadge));
      item.append(info, actions);
      list.append(item);
    }
    group.append(element("h4", label), list);
    sections.push(group);
  }
  tierReviewList.replaceChildren(...sections);
  tierReviewList.hidden = !sections.length;
  displayTierReviewStatus(sections.length ? "" : "没有匹配的群聊。");
}

async function loadTierReview(version) {
  reviewChannels = [];
  tierReviewSearch.disabled = true;
  tierReviewFilters.forEach(button => { button.disabled = true; });
  tierReviewList.hidden = true;
  displayTierReviewStatus("正在读取群聊…");
  try {
    const payload = await api("/api/channels/tiers");
    if (version !== memoryLoadVersion || currentView !== "memory") return;
    const channels = new Map(payload.active_channels.map(row => [sourceChannelKey(row), row]));
    for (const row of payload.items) {
      const key = sourceChannelKey(row);
      if (!channels.has(key)) channels.set(key, row);
    }
    reviewChannels = [...channels.values()];
    renderTierReview();
  } catch (error) {
    if (version === memoryLoadVersion && currentView === "memory") displayTierReviewStatus(error.message);
  } finally {
    if (version === memoryLoadVersion && currentView === "memory") {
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

async function memory() {
  const loadVersion = ++memoryLoadVersion;
  noteSelectVersion += 1;
  const [rules, index] = await Promise.all([api("/api/constitution"), api("/api/memory/index"), loadTierReview(loadVersion)]);
  if (loadVersion !== memoryLoadVersion || currentView !== "memory") return;
  $("#constitution").value = rules.text;
  selectedNote = undefined;
  $("#note-form").hidden = true;
  $("#note-empty").hidden = false;
  allMemoryNotes = index.notes || [];
  memoryNotesExpanded = false;
  notesSearchInput.value = "";
  notesSearchInput.hidden = allMemoryNotes.length <= memoryInitialVisible;
  $("#notes-count").textContent = `${numberFormat.format(allMemoryNotes.length)} 条`;
  await renderMemoryNotes({autoSelectDesktop: true});
}

/* Sources Health Drawer & Manual Refresh */
const sourcePanelsStorageKey = "radar-source-panels-open-v2";
const platformPanels = {
  health: $("#health-channels-drawer"),
};
const sourcePanelsDefault = {health: false};

function hasSavedHealthPanelState() {
  try {
    const saved = JSON.parse(localStorage.getItem(sourcePanelsStorageKey) || "{}");
    return typeof saved?.health === "boolean";
  } catch {
    return false;
  }
}

function loadSourcePanelsState() {
  try {
    const saved = JSON.parse(localStorage.getItem(sourcePanelsStorageKey) || "{}");
    return {
      health: typeof saved?.health === "boolean" ? saved.health : sourcePanelsDefault.health,
    };
  } catch {
    return {...sourcePanelsDefault};
  }
}

function saveSourcePanelsState() {
  try {
    localStorage.setItem(sourcePanelsStorageKey, JSON.stringify({
      health: Boolean(platformPanels.health?.open),
    }));
  } catch {}
}

{
  const initialPanels = loadSourcePanelsState();
  if (platformPanels.health) {
    platformPanels.health.open = initialPanels.health;
    platformPanels.health.addEventListener("toggle", saveSourcePanelsState);
  }
}

$("#health-drawer-collapse")?.addEventListener("click", () => {
  if (!platformPanels.health) return;
  platformPanels.health.open = false;
  platformPanels.health.scrollIntoView({block: "nearest", behavior: "smooth"});
});

const collectRefresh = $("#collect-refresh");
collectRefresh?.addEventListener("click", async () => {
  collectRefresh.disabled = true;
  status("正在采集并重新生成日报…", {persist: true});
  try {
    const result = await api("/api/collect/refresh", "POST");
    if (result.busy) {
      status("采集或日报正在运行，请稍后重试。");
      return;
    }
    eventDetailCache.clear();
    await Promise.all([reports(), loadSources()]);
    status("采集完成，日报已更新。");
  } catch (error) {
    status(error.message);
  } finally {
    collectRefresh.disabled = false;
  }
});

/* Watermarks Health Dashboard, Collapsible Groups & Local Blacklist */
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
const ctxMenuTier = $("#ctx-menu-tier");
const ctxMenuCopy = $("#ctx-menu-copy");
const channelActionSheet = $("#channel-action-sheet");
const actionSheetBadge = $("#action-sheet-badge");
const actionSheetTitle = $("#action-sheet-title");
const actionSheetMeta = $("#action-sheet-meta");
const actionSheetBlacklist = $("#action-sheet-blacklist");
const actionSheetTier = $("#action-sheet-tier");
const actionSheetCopy = $("#action-sheet-copy");
const actionSheetCancel = $("#action-sheet-cancel");

let activeContextRow;
let activeContextTrigger;
let activeSheetRow;
let activeSheetTrigger;
let activeSwipedItem;
let blacklistMutationBusy = false;
let renderedGroupDetails = [];

function isMobileViewport() {
  return window.matchMedia?.("(max-width: 767px)").matches ?? false;
}

function closeSwipeItem(item = activeSwipedItem) {
  if (!item) return;
  item.classList.remove("is-swiped", "is-swiping");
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
  if (restoreFocus === true) activeContextTrigger?.focus({preventScroll: true});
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
  metaEl.textContent = `ID: ${row.channel_id}`;
}

function openChannelContextMenu(row, clientX, clientY, trigger) {
  closeSwipeItem();
  closeChannelActionSheet();
  closeChannelContextMenu();
  activeContextRow = row;
  activeContextTrigger = trigger;
  trigger.setAttribute("aria-expanded", "true");
  populateChannelDialogMeta(ctxMenuBadge, ctxMenuTitle, ctxMenuSub, row);
  ctxMenuTier.textContent = channelTierAction(row, "群聊");
  channelContextMenu.hidden = false;
  channelContextMenu.style.left = "0px";
  channelContextMenu.style.top = "0px";
  const rect = channelContextMenu.getBoundingClientRect();
  const margin = 8;
  const x = Math.max(margin, Math.min(clientX, window.innerWidth - rect.width - margin));
  const y = Math.max(margin, Math.min(clientY, window.innerHeight - rect.height - margin));
  channelContextMenu.style.left = `${Math.round(x)}px`;
  channelContextMenu.style.top = `${Math.round(y)}px`;
  ctxMenuBlacklist.focus({preventScroll: true});
}

function openChannelActionSheet(row, trigger) {
  closeSwipeItem();
  closeChannelContextMenu();
  activeSheetRow = row;
  activeSheetTrigger = trigger;
  trigger.setAttribute("aria-expanded", "true");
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
    status(`已将「${row.channel_name}」放入本地黑名单（仅限 Mac mini）。`, {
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
    status(`已恢复「${row.channel_name || row.channel_id}」的本地采集。`);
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
ctxMenuTier.addEventListener("click", () => {
  const target = activeContextRow;
  closeChannelContextMenu(true);
  changeWatermarkTier(target);
});
ctxMenuCopy.addEventListener("click", () => {
  const target = activeContextRow;
  closeChannelContextMenu(true);
  copyChannelId(target);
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
  activeSheetTrigger?.focus({preventScroll: true});
  activeSheetTrigger = undefined;
});

channelContextMenu.addEventListener("keydown", event => {
  if (event.key === "Tab") {
    closeChannelContextMenu(true);
    return;
  }
  if (!["ArrowDown", "ArrowUp", "Home", "End"].includes(event.key)) return;
  const items = [...channelContextMenu.querySelectorAll("[role=menuitem]")];
  const index = items.indexOf(document.activeElement);
  const next = event.key === "Home" ? 0 : event.key === "End" ? items.length - 1
    : (index + (event.key === "ArrowDown" ? 1 : -1) + items.length) % items.length;
  event.preventDefault();
  items[next].focus();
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
  const maxDrag = 96;
  let tracking = false;
  let axis = null;
  let startX = 0;
  let startY = 0;
  let wasOpen = false;
  let currentOffset = 0;
  let longPressTimer;
  let longPressTriggered = false;
  let suppressClickUntil = 0;

  const clearLongPress = () => {
    clearTimeout(longPressTimer);
    longPressTimer = undefined;
  };

  card.addEventListener("contextmenu", event => {
    event.preventDefault();
    if (isMobileViewport()) openChannelActionSheet(row, menuBtn);
    else openChannelContextMenu(row, event.clientX, event.clientY, menuBtn);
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
    longPressTriggered = false;
    if (activeSwipedItem && activeSwipedItem !== swipeItem) closeSwipeItem();
    clearLongPress();
    if (!wasOpen) {
      longPressTimer = setTimeout(() => {
        longPressTimer = undefined;
        if (!tracking || axis !== null) return;
        longPressTriggered = true;
        tracking = false;
        suppressClickUntil = Date.now() + 400;
        navigator.vibrate?.(15);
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
      currentOffset = Math.max(-maxDrag, Math.min(0, base + dx));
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
  if (row.error) return ["error", "异常"];
  if (row.overdue) return ["warn", "超时"];
  if (row.is_passive_channel && row.recent_24h_count === 0) return ["neutral", "静默"];
  return ["ok", "正常"];
}

function buildWatermarkCard(row) {
  const manageable = blacklistableSources.has(row.source) && !row.is_sync_heartbeat;
  const card = element(manageable ? "div" : "li", null, manageable ? "watermark-card is-manageable" : "watermark-card");
  const top = element("div", null, "watermark-top");
  const name = element("div", null, "watermark-name");
  const badge = element("span", row.source_label || sourceLabel(row.source), "source-badge");
  if (row.source) badge.dataset.source = row.source;
  const titleSpan = element("span", row.channel_name);
  titleSpan.title = row.channel_name;
  name.append(badge, titleSpan);

  const [stateClass, stateText] = watermarkState(row);
  const topRight = element("div", null, "watermark-top-right");
  topRight.append(element("span", stateText, `status-pill ${stateClass}`));
  let menuBtn;
  if (manageable) {
    menuBtn = createButton("⋯", "watermark-menu-btn");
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
        openChannelContextMenu(row, rect.left, rect.bottom + 6, menuBtn);
      }
    });
    topRight.append(menuBtn);
  }
  top.append(name, topRight);

  const meta = element("div", null, "watermark-meta");
  const rel = formatRelativeTime(row.last_success);
  const exact = formatTimeStamp(row.last_success);
  const prefix = row.is_sync_heartbeat ? "最近同步 " : row.is_passive_channel ? "最近入库 " : "";
  const lastSuccess = exact ? `${rel} (${exact})` : prefix ? "暂无记录" : rel;
  meta.append(element("span", prefix + lastSuccess));
  if (row.is_active_feed) meta.append(element("span", "we-mp-rss 主动拉取"));
  if (!row.is_sync_heartbeat && Number.isFinite(row.recent_24h_count)) {
    meta.append(element("span", `近 24h 入库 ${numberFormat.format(row.recent_24h_count)} 条`));
  }
  if (manageable && row.tier === "high") {
    const tierBadge = element("span", "★ 高价值", "channel-tier-badge");
    tierBadge.dataset.tier = "high";
    meta.append(tierBadge);
  }
  card.append(top, meta);
  if (row.error) card.append(element("p", row.error, "watermark-error"));

  if (!manageable) return card;

  const swipeItem = element("li", null, "watermark-swipe-item");
  const swipeActions = element("div", null, "watermark-swipe-actions");
  const swipeBtn = createButton("拉黑", "watermark-swipe-btn");
  swipeBtn.setAttribute("aria-label", `将 ${row.channel_name} 放入黑名单`);
  swipeBtn.addEventListener("click", event => {
    event.stopPropagation();
    blacklistChannel(row);
  });
  swipeActions.append(swipeBtn);
  swipeItem.append(swipeActions, card);
  attachManageableGestures(swipeItem, card, row, menuBtn);
  return swipeItem;
}

function updateToggleAllButton() {
  if (!renderedGroupDetails.length) {
    watermarkToggleAllBtn.hidden = true;
    return;
  }
  watermarkToggleAllBtn.hidden = false;
  const allOpen = renderedGroupDetails.every(details => details.open);
  watermarkToggleAllBtn.textContent = allOpen ? "折叠全部群组" : "展开全部群组";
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
  const titleWrap = element("div", null, "watermark-group-title");
  const badge = element("span", sourceRows[0]?.source_label || sourceLabel(source), "source-badge");
  badge.dataset.source = source;
  const groupTitle = watermarkGroupTitles.get(source) || sourceLabel(source);
  const unit = watermarkGroupUnits.get(source) || "个通道";
  const heartbeatRows = sourceRows.filter(row => row.is_sync_heartbeat);
  const channelRows = sourceRows.filter(row => !row.is_sync_heartbeat);
  const channelCount = channelRows.length;
  titleWrap.append(badge, element("span", groupTitle), element("span", `${numberFormat.format(channelCount)} ${unit}`, "count-chip"));
  if (blacklistedCount > 0) {
    titleWrap.append(element("span", `已屏蔽 ${numberFormat.format(blacklistedCount)}`, "count-chip"));
  }

  let errorCount = 0;
  let warnCount = 0;
  let total24h = 0;
  for (const row of sourceRows) {
    if (row.error) errorCount += 1;
    else if (row.overdue) warnCount += 1;
    if (Number.isFinite(row.recent_24h_count)) total24h += row.recent_24h_count;
  }
  const summaryMeta = element("div", null, "watermark-group-summary-meta");
  if (heartbeatRows.length) {
    const hb = heartbeatRows[0];
    const hbRel = formatRelativeTime(hb.last_success);
    const hbExact = formatTimeStamp(hb.last_success);
    const hbLabel = hb.error
      ? "MacBook 同步异常"
      : hb.overdue
        ? "MacBook 同步超时"
        : `MacBook 同步 ${hbRel}`;
    const hbClass = hb.error
      ? "watermark-sync-meta is-error"
      : hb.overdue
        ? "watermark-sync-meta is-warn"
        : "watermark-sync-meta";
    const hbNode = element("span", hbLabel, hbClass);
    hbNode.title = hb.error
      ? hb.error
      : hbExact
        ? `MacBook 离线同步 · 最近成功 ${hbExact}`
        : "MacBook 离线同步 · 暂无记录";
    summaryMeta.append(hbNode);
  }
  summaryMeta.append(element("span", `近 24h ${numberFormat.format(total24h)} 条`));
  const statusWrap = element("div", null, "watermark-group-status");
  if (errorCount || warnCount) {
    const issues = [errorCount && `${errorCount} 异常`, warnCount && `${warnCount} 超时`].filter(Boolean).join(" / ");
    statusWrap.append(element("span", issues, `status-pill ${errorCount ? "error" : "warn"}`));
  } else {
    statusWrap.append(element("span", "全部正常", "status-pill ok"));
  }
  statusWrap.append(element("span", "▾", "watermark-group-chevron"));
  summary.append(titleWrap, summaryMeta, statusWrap);

  const body = element("div", null, "watermark-group-body");
  for (const hb of heartbeatRows) {
    if (hb.error) {
      body.append(element("p", `MacBook 同步异常：${hb.error}`, "watermark-sync-alert"));
    }
  }
  const showSearch = channelRows.length > 5;
  const showHint = blacklistableSources.has(source) && channelCount > 0;
  const grid = element("ul", null, "watermark-grid");
  const sortedRows = [...channelRows].sort((a, b) => watermarkPriority(a) - watermarkPriority(b));

  const renderFiltered = () => {
    const keyword = (watermarkGroupQueries.get(source) || "").trim().toLowerCase();
    const filter = watermarkGroupFilters.get(source) || "";
    const filtered = sortedRows.filter(row => matchesChannelSearch(row, keyword)
      && (!filter || (filter === "high" ? row.tier === "high" : watermarkState(row)[0] === filter)));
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
      input.placeholder = `筛选${groupTitle}名称或 ID…`;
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
      toolbar.append(filter, element("span", "点 ⋯、右键或长按可调整分级或拉黑", "watermark-hint"));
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
    const collapseBtn = createButton(`收起「${groupTitle}」▴`, "ghost-pill watermark-group-collapse");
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
    if (group) group.hidden = true;
    host.hidden = true;
    host.replaceChildren();
    return;
  }
  if (group) group.hidden = false;
  host.hidden = false;
  const details = element("details", null, "panel watermark-group blacklist-drawer");
  details.open = openWatermarkGroups.has("__blacklist__");

  const summary = element("summary", null, "watermark-group-summary");
  const titleWrap = element("div", null, "watermark-group-title");
  titleWrap.append(
    element("span", "本地黑名单"),
    element("span", `${numberFormat.format(items.length)} 个已屏蔽`, "count-chip"),
    element("span", "仅 Mac mini 本地生效", "blacklist-local-badge"),
  );
  const summaryMeta = element("div", null, "watermark-group-summary-meta");
  summaryMeta.append(element("span", "不同步 MacBook"));
  const statusWrap = element("div", null, "watermark-group-status");
  statusWrap.append(element("span", "▾", "watermark-group-chevron"));
  summary.append(titleWrap, summaryMeta, statusWrap);

  const body = element("div", null, "watermark-group-body");
  body.append(element("p", "黑名单中的群将跳过本地入库、OCR/视觉识别、超时告警与日报生成；MacBook 侧本地采集不受影响。", "blacklist-note"));

  const list = element("ul", null, "blacklist-list");
  for (const entry of items) {
    const li = element("li", null, "blacklist-row");
    const info = element("div", null, "blacklist-row-info");
    const title = element("div", null, "blacklist-row-title");
    const badge = element("span", entry.source_label || sourceLabel(entry.source), "source-badge");
    if (entry.source) badge.dataset.source = entry.source;
    const nameEl = element("span", entry.channel_name || entry.channel_id);
    nameEl.title = entry.channel_name || entry.channel_id;
    title.append(badge, nameEl);

    const exact = formatTimeStamp(entry.created_at);
    const metaText = [`ID: ${entry.channel_id}`, exact ? `屏蔽于 ${exact}` : ""].filter(Boolean).join(" · ");
    info.append(title, element("div", metaText, "blacklist-row-meta"));

    const restoreBtn = createButton("恢复采集", "blacklist-restore-btn");
    restoreBtn.addEventListener("click", () => restoreBlacklistedChannel(entry));
    li.append(info, restoreBtn);
    list.append(li);
  }
  body.append(list);
  details.append(summary, body);
  details.addEventListener("toggle", () => {
    if (details.open) openWatermarkGroups.add("__blacklist__");
    else openWatermarkGroups.delete("__blacklist__");
    saveOpenWatermarkGroups();
  });
  host.replaceChildren(details);
}

async function watermarks({focusChannel} = {}) {
  const container = $("#watermarks");
  const summaryPill = $("#health-summary");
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
    if (groupedSources.length) {
      const head = element("div", null, "watermark-subhead");
      head.append(element("span", "直连信息源"), element("span", `${numberFormat.format(flatRows.length)} 个`, "count-chip"));
      flatSection.append(head);
    }
    const flatGrid = element("ul", null, "watermark-grid");
    flatGrid.append(...flatRows.map(buildWatermarkCard));
    flatSection.append(flatGrid);
    nodes.push(flatSection);
  }
  renderedGroupDetails = groupedSources.map(source =>
    buildWatermarkGroup(source, bySource.get(source) || [], blacklistCounts.get(source) || 0));
  if (renderedGroupDetails.length) {
    const groupSection = element("div", null, "watermark-section");
    if (flatRows.length) {
      const head = element("div", null, "watermark-subhead");
      head.append(element("span", "群组与多通道源"), element("span", `${numberFormat.format(renderedGroupDetails.length)} 类`, "count-chip"));
      groupSection.append(head);
    }
    const groupStack = element("div", null, "watermark-group-stack");
    groupStack.append(...renderedGroupDetails);
    groupSection.append(groupStack);
    nodes.push(groupSection);
  }

  if (!nodes.length) {
    const emptyGrid = element("ul", null, "watermark-grid");
    const msg = blacklisted.length ? "当前所有已入库通道均已在本地黑名单中。" : "采集尚未运行。";
    emptyGrid.append(element("li", msg, "watermark-card"));
    nodes.push(emptyGrid);
  }
  container.replaceChildren(...nodes);
  if (focusChannel && currentView === "sources") {
    const key = sourceChannelKey(focusChannel);
    const button = [...container.querySelectorAll("[data-channel-key]")].find(node => node.dataset.channelKey === key);
    const filter = renderedGroupDetails.find(node => node.dataset.source === focusChannel.source)?.querySelector("select");
    (button || filter)?.focus({preventScroll: true});
  }
  const drawerCounts = $("#health-drawer-counts");
  if (drawerCounts) {
    const countParts = [
      flatRows.length ? `${numberFormat.format(flatRows.length)} 个直连` : "",
      renderedGroupDetails.length ? `${numberFormat.format(renderedGroupDetails.length)} 个群组源` : "",
    ].filter(Boolean);
    drawerCounts.textContent = countParts.length ? countParts.join(" · ") : "暂无明细";
  }
  if ((errorCount > 0 || warnCount > 0) && !hasSavedHealthPanelState() && platformPanels.health) {
    platformPanels.health.open = true;
  }
  updateToggleAllButton();
  renderBlacklistDrawer(blacklisted);

  const blacklistSuffix = blacklisted.length ? ` · 已屏蔽 ${numberFormat.format(blacklisted.length)}` : "";
  if (!rows.length) {
    summaryPill.textContent = blacklisted.length ? `0 个活跃通道${blacklistSuffix}` : "尚未运行";
    summaryPill.className = "status-pill neutral";
  } else if (errorCount || warnCount) {
    const issues = [errorCount && `${errorCount} 异常`, warnCount && `${warnCount} 超时`].filter(Boolean).join(" / ");
    summaryPill.textContent = `${numberFormat.format(rows.length)} 个通道 · ${issues}${blacklistSuffix}`;
    summaryPill.className = `status-pill ${errorCount ? "error" : "warn"}`;
  } else {
    summaryPill.textContent = `${numberFormat.format(rows.length)} 个通道全部正常${blacklistSuffix}`;
    summaryPill.className = "status-pill ok";
  }
}

async function refreshPushStatus() {
  const pill = $("#push-status");
  if (!("serviceWorker" in navigator) || !("PushManager" in window) || !("Notification" in window)) {
    pill.textContent = "需从 iPhone 主屏幕或桌面浏览器开启";
    pill.className = "status-pill neutral";
    return;
  }
  if (Notification.permission === "denied") {
    pill.textContent = "浏览器通知权限已拒绝";
    pill.className = "status-pill warn";
    return;
  }
  try {
    await ensureServiceWorker();
    const reg = await navigator.serviceWorker.ready;
    const sub = await reg.pushManager.getSubscription();
    if (sub) {
      pill.textContent = "当前设备已订阅";
      pill.className = "status-pill ok";
      $("#subscribe").classList.remove("primary");
      $("#push-test").classList.add("primary");
    } else {
      pill.textContent = "当前设备未订阅";
      pill.className = "status-pill neutral";
      $("#subscribe").classList.add("primary");
      $("#push-test").classList.remove("primary");
    }
  } catch {
    pill.textContent = "推送状态未知";
    pill.className = "status-pill neutral";
  }
}

async function loadSources() {
  await Promise.all([
    watermarks().catch(error => {
      renderedGroupDetails = [];
      updateToggleAllButton();
      const blacklistGroup = $("#sources-group-blacklist");
      if (blacklistGroup) blacklistGroup.hidden = true;
      $("#channel-blacklist-host").hidden = true;
      const drawerCounts = $("#health-drawer-counts");
      if (drawerCounts) drawerCounts.textContent = "加载失败";
      if (platformPanels.health) platformPanels.health.open = true;
      $("#health-summary").textContent = "加载失败";
      $("#health-summary").className = "status-pill error";
      const grid = element("ul", null, "watermark-grid");
      grid.append(element("li", error.message, "watermark-card"));
      $("#watermarks").replaceChildren(grid);
    }),
    refreshPushStatus(),
  ]);
}

let emailActionsShowResolved = false;
let emailActionsLoadVersion = 0;

function updateEmailActionsBadge(count) {
  const badge = $("#mail-actions-nav-badge");
  if (!badge) return;
  const total = Number.isFinite(count) ? Math.max(0, count) : 0;
  badge.textContent = total > 99 ? "99+" : String(total);
  badge.hidden = total === 0;
}

async function refreshEmailActionsBadge() {
  const data = await api("/api/email/actions?limit=1");
  updateEmailActionsBadge(data.pending_count);
}

async function loadEmailActions() {
  const loadVersion = ++emailActionsLoadVersion;
  const container = $("#mail-actions");
  const data = await api(`/api/email/actions?include_resolved=${emailActionsShowResolved ? "true" : "false"}`);
  if (loadVersion !== emailActionsLoadVersion || currentView !== "mail-actions") return;
  updateEmailActionsBadge(data.pending_count);

  const intro = element("div", null, "section-intro mail-actions-header");
  const titleWrap = element("div");
  const headingRow = element("div", null, "title-with-pill");
  headingRow.append(
    element("h2", "事务邮件"),
    element("span", `待处理 ${numberFormat.format(data.pending_count || 0)} 封`, "count-chip"),
  );
  titleWrap.append(
    headingRow,
    element("p", "A 类事务、账单、安全与真人来信独立汇总于此，不与每日资讯混排。", "panel-subtitle"),
  );
  intro.append(titleWrap);
  if ((data.resolved_count || 0) > 0 || emailActionsShowResolved) {
    const toggleBtn = createButton(
      emailActionsShowResolved ? "仅看未处理" : `显示已处理 (${numberFormat.format(data.resolved_count || 0)})`,
      "ghost-pill",
    );
    toggleBtn.addEventListener("click", () => {
      emailActionsShowResolved = !emailActionsShowResolved;
      loadEmailActions().catch(error => status(error.message));
    });
    intro.append(toggleBtn);
  }

  const items = data.items || [];
  if (!items.length) {
    const empty = element("div", null, "panel");
    empty.append(element("p", emailActionsShowResolved ? "暂无 A 类事务邮件记录。" : "暂无待处理的 A 类事务邮件。", "report-empty"));
    container.replaceChildren(intro, empty);
    return;
  }

  const list = element("div", null, "mail-actions-list");
  for (const item of items) {
    const ev = reportEvent(item);
    const card = renderEvent(ev, proxyImages(ev.images), {});
    const isResolved = Boolean(ev.email_meta?.resolved);
    if (isResolved) card.classList.add("is-resolved");
    const resolveBtn = createButton(isResolved ? "恢复待处理" : "✓ 标记已处理", "mail-action-resolve-btn");
    resolveBtn.addEventListener("click", async () => {
      resolveBtn.disabled = true;
      try {
        await api(`/api/email/actions/${encodeURIComponent(ev.memory_id)}/resolve`, "POST", {resolved: !isResolved});
        status(isResolved ? "已恢复为待处理。" : "已标记为已处理。");
        await loadEmailActions();
      } catch (error) {
        status(error.message);
        resolveBtn.disabled = false;
      }
    });
    const actionsRow = card.querySelector(".event-actions");
    if (actionsRow) actionsRow.append(resolveBtn);
    else card.append(resolveBtn);
    list.append(card);
  }
  container.replaceChildren(intro, list);
}

let currentView = "reports";
async function show(view) {
  currentView = view;
  if (view !== "sources") {
    closeChannelMenus();
  }
  for (const tab of document.querySelectorAll("[data-view]")) {
    const active = tab.dataset.view === view;
    tab.setAttribute("aria-pressed", String(active));
  }
  for (const panelId of ["reports", "mail-actions", "memory", "sources"]) {
    $("#" + panelId).hidden = panelId !== view;
  }
  $("#active-edition-badge").hidden = view !== "reports" || !latestReports.length;
  await {reports, "mail-actions": loadEmailActions, memory, sources: loadSources}[view]();
}

async function load() {
  try {
    await show("reports");
    $("#login").hidden = true;
    $("#content").hidden = false;
    $("#desktop-nav").hidden = false;
    $("#logout").hidden = tailnetAuth;
    status("");
    refreshEmailActionsBadge().catch(() => {});
  } catch (error) {
    clearReports();
    selectedNote = undefined;
    $("#note-form").hidden = true;
    $("#note-empty").hidden = false;
    $("#note-text").value = "";
    $("#login").hidden = error.status !== 401;
    $("#content").hidden = true;
    $("#desktop-nav").hidden = true;
    $("#logout").hidden = true;
    status(error.status === 401 ? "" : error.message, {persist: true});
  }
}

$("#login").addEventListener("submit", async event => {
  event.preventDefault();
  try {
    await api("/api/auth/login", "POST", {token: $("#token").value});
    $("#token").value = "";
    await load();
  } catch (error) { status(error.message); }
});

$("#logout").addEventListener("click", async () => {
  try {
    await api("/api/auth/logout", "POST");
  } catch (error) {
    if (error.status !== 401 && error.status !== 403) {
      status("退出未确认，请检查连接并重试。");
      return;
    }
  }
  clearReports();
  await load();
});

document.querySelectorAll("[data-view]").forEach(button =>
  button.addEventListener("click", () => show(button.dataset.view).catch(error => status(error.message))));

$("#constitution-form").addEventListener("submit", async event => {
  event.preventDefault();
  try {
    await api("/api/constitution", "PUT", {text: $("#constitution").value});
    status("兴趣宪法已保存。");
  } catch (error) { status(error.message); }
});

$("#note-form").addEventListener("submit", async event => {
  event.preventDefault();
  if (!selectedNote) return;
  try {
    await api("/api/memory/notes/" + encodeURIComponent(selectedNote), "PUT", {text: $("#note-text").value});
    status("记忆已保存。");
  } catch (error) { status(error.message); }
});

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
    status("请在支持 Web Push 的浏览器中打开。iPhone 上需先添加到主屏幕。");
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
    status("推送已订阅。");
    await refreshPushStatus();
  } catch (error) { status(error.message); }
}

$("#subscribe").addEventListener("click", () => subscribe(false));
$("#resubscribe").addEventListener("click", () => subscribe(true));
$("#push-test").addEventListener("click", async () => {
  try {
    const response = await api("/api/push/test", "POST");
    status(response.delivered ? "测试推送已发送。" : "没有可用的推送订阅。");
  } catch (error) { status(error.message); }
});
if ("serviceWorker" in navigator) ensureServiceWorker().catch(() => {});
load();
