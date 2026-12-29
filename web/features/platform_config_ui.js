import { sourcesApi } from '../api/sources_client.js';
import { badge, clearNode, el } from '../ui/components.js';

export const XHS_BUCKET_FILTERS = [
  ['', '全部'],
  ['interest', '兴趣命中'],
  ['explore', '破茧探索'],
  ['blocked', '已拦截'],
];

export const XHS_BUCKET_META = {
  interest: ['兴趣命中', 'badge-ok'],
  keep: ['兴趣命中', 'badge-ok'],
  explore: ['破茧探索', 'badge-tier-panorama'],
  blocked: ['已拦截', 'badge-tier-correction'],
  drop: ['已拦截', 'badge-tier-correction'],
  reject: ['已拦截', 'badge-tier-correction'],
  skip: ['已跳过', 'badge-minority'],
};

const setStatus = (node, text, tone = '') => {
  if (!node) return;
  node.textContent = text || '';
  node.className = `settings-status ${tone ? `is-${tone}` : ''}`.trim();
};

const splitList = (raw) => String(raw || '').split(/[\n,，、]+/).map((s) => s.trim()).filter(Boolean);
const joinList = (arr) => (Array.isArray(arr) ? arr.join(', ') : String(arr || ''));

const makeToggle = (id, label, checked = false) => {
  const input = el('input', { type: 'checkbox', id, 'aria-label': label });
  input.checked = Boolean(checked);
  const node = el('label', { className: 'cfg-switch-item', for: id }, [
    el('span', { className: 'hig-switch' }, [input, el('span', { className: 'hig-switch-track' })]),
    el('span', { textContent: label }),
  ]);
  return { input, node };
};

const numField = (label, min, max, step = '1') => {
  const input = el('input', { type: 'number', className: 'settings-input', min: String(min), ...(max !== undefined ? { max: String(max) } : {}), step, 'aria-label': label });
  const node = el('label', { className: 'cfg-field' }, [
    el('span', { className: 'cfg-field-label', textContent: label }), input,
  ]);
  return { input, node };
};

const textField = (label, input) => el('label', { className: 'cfg-field cfg-field-wide' }, [
  el('span', { className: 'cfg-field-label', textContent: label }), input,
]);

export function createXhsConfigCard(onStatus) {
  const enSw = makeToggle('xhs-cfg-enabled', '启用小红书采集', false);
  const homeSw = makeToggle('xhs-cfg-home', '采集首页推荐流', true);
  const preSw = makeToggle('xhs-cfg-prescreen', '点击前预筛选', true);
  const kwIn = el('input', { type: 'text', className: 'settings-input', placeholder: '关键词（逗号分隔，如 AI Agent, 数码评测）', 'aria-label': '小红书关键词' });
  const blkIn = el('input', { type: 'text', className: 'settings-input', placeholder: '屏蔽话题（逗号分隔）', 'aria-label': '屏蔽话题' });
  const kwPer = numField('每轮关键词', 0, 20);
  const maxDet = numField('每轮详情上限', 1, 50);
  const intSlots = numField('兴趣配额', 0, 30);
  const expSlots = numField('破茧配额', 0, 20);
  const minScore = numField('最低点击分', 0, 10, '0.1');
  const saveBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '保存采集策略' });
  const runBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '立即采集小红书' });
  const stEl = el('span', { className: 'settings-status' });

  async function load() {
    try {
      const d = await sourcesApi.getXhsConfig();
      const c = d.config || d || {};
      enSw.input.checked = Boolean(c.enabled ?? false);
      homeSw.input.checked = Boolean(c.collect_home_feed ?? true);
      preSw.input.checked = Boolean(c.pre_click_screening_enabled ?? true);
      kwIn.value = joinList(c.keywords);
      blkIn.value = joinList(c.blocked_topics);
      kwPer.input.value = String(c.keywords_per_run ?? 2);
      maxDet.input.value = String(c.max_details_per_run ?? 10);
      intSlots.input.value = String(c.interest_slots ?? 6);
      expSlots.input.value = String(c.explore_slots ?? 2);
      minScore.input.value = String(c.min_click_score ?? 0);
    } catch (err) {
      setStatus(stEl, `读取策略失败：${err.message}`, 'err');
    }
  }

  saveBtn.addEventListener('click', async () => {
    saveBtn.disabled = true; setStatus(stEl, '正在保存…', 'warn');
    try {
      const payload = {
        enabled: enSw.input.checked,
        collect_home_feed: homeSw.input.checked,
        pre_click_screening_enabled: preSw.input.checked,
        keywords: splitList(kwIn.value),
        blocked_topics: splitList(blkIn.value),
        keywords_per_run: Number(kwPer.input.value) || 0,
        max_details_per_run: Number(maxDet.input.value) || 1,
        interest_slots: Number(intSlots.input.value) || 0,
        explore_slots: Number(expSlots.input.value) || 0,
        min_click_score: Number(minScore.input.value) || 0,
      };
      await sourcesApi.saveXhsConfig(payload);
      setStatus(stEl, '小红书采集策略已保存', 'ok');
      onStatus?.('小红书采集策略已保存', 'ok');
    } catch (err) {
      setStatus(stEl, `保存失败：${err.message}`, 'err');
    } finally { saveBtn.disabled = false; }
  });

  runBtn.addEventListener('click', async () => {
    runBtn.disabled = true; setStatus(stEl, '正在启动小红书采集…', 'warn');
    try {
      const r = await sourcesApi.runCollect({ source: 'xiaohongshu' });
      setStatus(stEl, r.already_running ? '已有采集任务运行中' : '已启动小红书采集任务', 'ok');
    } catch (err) {
      setStatus(stEl, `启动失败：${err.message}`, 'err');
    } finally { runBtn.disabled = false; }
  });

  const node = el('div', { className: 'settings-row is-stack cfg-section' }, [
    el('div', { className: 'settings-row-title', textContent: '小红书采集策略（XhsConfig）' }),
    el('div', { className: 'cfg-switches' }, [enSw.node, homeSw.node, preSw.node]),
    el('div', { className: 'cfg-grid cfg-grid-2' }, [textField('兴趣关键词（逗号分隔）', kwIn), textField('屏蔽话题（逗号分隔）', blkIn)]),
    el('div', { className: 'cfg-grid' }, [kwPer.node, maxDet.node, intSlots.node, expSlots.node, minScore.node]),
    el('div', { className: 'cfg-actions' }, [saveBtn, runBtn, stEl]),
  ]);
  return { node, load };
}

export function createBiliDiscoveryCard() {
  const popSw = makeToggle('bili-cfg-pop', '采集全站热门', true);
  const subSw = makeToggle('bili-cfg-sub', '抓取字幕', true);
  const popLim = numField('热门条数', 1, 100);
  const kwPer = numField('每轮词数', 0, 10);
  const kwIn = el('input', { type: 'text', className: 'settings-input', placeholder: '破茧探索关键词（逗号分隔）', 'aria-label': '探索关键词' });
  const testIn = el('input', { type: 'search', className: 'settings-input', placeholder: '测试搜索词', 'aria-label': '测试搜索词' });
  const saveBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '保存探索配置' });
  const testBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '测试搜索' });
  const stEl = el('span', { className: 'settings-status' });
  const previewEl = el('div', { className: 'src-list is-hidden', style: 'border:1px solid var(--border);border-radius:10px;background:var(--surface);' });

  async function load() {
    try {
      const d = await sourcesApi.getBilibiliDiscoveryConfig();
      const c = d.config || d || {};
      popSw.input.checked = Boolean(c.popular_enabled ?? true);
      subSw.input.checked = Boolean(c.fetch_subtitles ?? true);
      popLim.input.value = String(c.popular_limit ?? 20);
      kwPer.input.value = String(c.keywords_per_run ?? 1);
      kwIn.value = joinList(c.discovery_keywords);
    } catch (err) { setStatus(stEl, `读取探索配置失败：${err.message}`, 'err'); }
  }

  saveBtn.addEventListener('click', async () => {
    saveBtn.disabled = true; setStatus(stEl, '正在保存探索配置…', 'warn');
    try {
      await sourcesApi.saveBilibiliDiscoveryConfig({
        popular_enabled: popSw.input.checked,
        fetch_subtitles: subSw.input.checked,
        popular_limit: Number(popLim.input.value) || 20,
        keywords_per_run: Number(kwPer.input.value) || 0,
        discovery_keywords: splitList(kwIn.value),
      });
      setStatus(stEl, 'B 站探索配置已保存', 'ok');
    } catch (err) { setStatus(stEl, `保存失败：${err.message}`, 'err'); }
    finally { saveBtn.disabled = false; }
  });

  testBtn.addEventListener('click', async () => {
    const kw = testIn.value.trim() || splitList(kwIn.value)[0] || '';
    if (!kw) return setStatus(stEl, '请输入测试搜索词', 'warn');
    testBtn.disabled = true; setStatus(stEl, `正在检索“${kw}”…`, 'warn');
    try {
      const d = await sourcesApi.searchBilibiliDiscovery({ keyword: kw, limit: 5 });
      const items = Array.isArray(d.items) ? d.items : (Array.isArray(d.results) ? d.results : (Array.isArray(d) ? d : []));
      clearNode(previewEl); previewEl.classList.remove('is-hidden');
      if (!items.length) previewEl.appendChild(el('div', { className: 'src-empty', textContent: '未返回匹配视频。' }));
      else items.slice(0, 5).forEach((v) => previewEl.appendChild(el('div', { className: 'src-item' }, [
        el('div', { className: 'src-item-main' }, [
          el('div', { className: 'src-item-head' }, [el('span', { className: 'src-item-title', textContent: v.title || v.bvid || '未命名' }), v.author ? badge(String(v.author)) : null]),
          v.bvid ? el('div', { className: 'src-item-meta', textContent: String(v.bvid) }) : null,
        ]),
      ])));
      setStatus(stEl, `命中 ${items.length} 条结果`, 'ok');
    } catch (err) { setStatus(stEl, `测试搜索失败：${err.message}`, 'err'); }
    finally { testBtn.disabled = false; }
  });

  const node = el('div', { className: 'settings-row is-stack cfg-section' }, [
    el('div', { className: 'settings-row-title', textContent: '破茧探索配置（热门 / 字幕 / 关键词）' }),
    el('div', { className: 'cfg-switches' }, [popSw.node, subSw.node]),
    el('div', { className: 'cfg-grid' }, [popLim.node, kwPer.node, textField('探索关键词（逗号分隔）', kwIn), textField('快速测试搜索词', testIn)]),
    el('div', { className: 'cfg-actions' }, [saveBtn, testBtn, stEl]),
    previewEl,
  ]);
  return { node, load };
}

export function createTgConfigCard() {
  const lookback = numField('首次回溯(h)', 1, 720);
  const initLim = numField('首次单频道', 1, 200);
  const lim = numField('常规单频道', 1, 200);
  const perRun = numField('单轮频道数(0=全部)', 0, 500);
  const conc = numField('并发数', 1, 10);
  const saveBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '保存采集参数' });
  const stEl = el('span', { className: 'settings-status' });

  async function load() {
    try {
      const d = await sourcesApi.getTelegramConfig();
      const c = d.config || d || {};
      lookback.input.value = String(c.initial_lookback_hours ?? 48);
      initLim.input.value = String(c.initial_limit_per_channel ?? 20);
      lim.input.value = String(c.limit_per_channel ?? 30);
      perRun.input.value = String(c.channels_per_run ?? 0);
      conc.input.value = String(c.channel_concurrency ?? 3);
    } catch (err) { setStatus(stEl, `读取采集参数失败：${err.message}`, 'err'); }
  }

  saveBtn.addEventListener('click', async () => {
    saveBtn.disabled = true; setStatus(stEl, '正在保存…', 'warn');
    try {
      await sourcesApi.saveTelegramConfig({
        initial_lookback_hours: Number(lookback.input.value) || 48,
        initial_limit_per_channel: Number(initLim.input.value) || 20,
        limit_per_channel: Number(lim.input.value) || 30,
        channels_per_run: Number(perRun.input.value) || 0,
        channel_concurrency: Number(conc.input.value) || 3,
      });
      setStatus(stEl, 'Telegram 采集参数已保存', 'ok');
    } catch (err) { setStatus(stEl, `保存失败：${err.message}`, 'err'); }
    finally { saveBtn.disabled = false; }
  });

  const node = el('div', { className: 'settings-row is-stack cfg-section' }, [
    el('div', { className: 'settings-row-title', textContent: 'Telegram 采集节奏与并发参数' }),
    el('div', { className: 'cfg-grid' }, [lookback.node, initLim.node, lim.node, perRun.node, conc.node]),
    el('div', { className: 'cfg-actions' }, [saveBtn, stEl]),
  ]);
  return { node, load };
}
