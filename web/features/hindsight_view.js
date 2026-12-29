import { api } from '../api/client.js';
import { badge, clearNode, el, formatMs } from '../ui/components.js';

function renderTracebackTable(rows) {
  return el('table', { className: 'funnel-table' }, [
    el('thead', {}, [
      el('tr', {}, [
        el('th', { textContent: '热点议题' }),
        el('th', { textContent: 'V1 T+0 (发布/采集)' }),
        el('th', { textContent: 'V2 T+0 观察数' }),
        el('th', { textContent: 'V2 成刊' }),
        el('th', { textContent: '回溯对比说明' }),
      ]),
    ]),
    el('tbody', {}, rows.map((r) => {
      const v1Total = Number(r.v1_total_items ?? 0);
      const v1T0 = Number(r.v1_t0_items ?? 0);
      const v1Pub = Number(r.v1_t0_published ?? 0);
      const v1Missed = Number(r.v1_t0_missed ?? Math.max(0, v1T0 - v1Pub));
      const v2Obs = Number(r.v2_t0_observed ?? 0);
      const v2Pub = Boolean(r.v2_published);
      const v1Text = v1Total > 0 ? `${v1Pub} / ${v1T0}（总 ${v1Total}）` : '0 / 0';
      const note = r.note || r.reason || r.detail || [
        r.window ? `窗口 ${r.window}` : '',
        v1Missed > 0 ? `V1 漏发 ${v1Missed}` : '',
        v2Pub ? 'V2 已成刊' : (v2Obs > 0 ? 'V2 已入观察未成刊' : 'V2 T+0 未命中'),
      ].filter(Boolean).join(' · ');
      return el('tr', {}, [
        el('td', { textContent: String(r.topic || r.title || r.subject || r.id || '未命名议题') }),
        el('td', { textContent: v1Text }),
        el('td', { textContent: String(v2Obs) }),
        el('td', {}, [badge(v2Pub ? '已成刊' : '未成刊', v2Pub ? 'badge-ok' : 'badge-minority')]),
        el('td', { textContent: String(note) }),
      ]);
    })),
  ]);
}

export async function renderHindsightView(container, refresh = false) {
  if (!container) return;
  clearNode(container);
  container.appendChild(el('div', {
    className: 'empty-state',
    textContent: refresh ? '正在重新计算 7 阶段跨代漏报漏斗…' : '正在加载 7 阶段跨代漏报漏斗…',
  }));

  try {
    const data = await api.getHindsight(refresh);
    clearNode(container);

    const stages = Array.isArray(data.stages) ? data.stages : [];
    const traceback = Array.isArray(data.hot_topics_traceback) ? data.hot_topics_traceback : [];
    const refreshBtn = el('button', { type: 'button', className: 'btn-ghost', textContent: '重新计算复盘' });
    refreshBtn.addEventListener('click', () => {
      refreshBtn.disabled = true;
      renderHindsightView(container, true);
    });

    const header = el('div', { className: 'panel-card' }, [
      el('div', { style: 'display:flex;justify-content:space-between;align-items:flex-start;gap:12px;flex-wrap:wrap;' }, [
        el('div', {}, [
          el('h2', { textContent: 'V1 vs V2 跨代事后回溯漏斗（7-Stage Hindsight Funnel）' }),
          el('p', {
            className: 'muted',
            textContent: data.summary || '基于 T+3d/7d 爆发议题倒查 T+0d 采到却漏报的精确失守阶段（只读评测，绝不自动回写线上一级阈值）。',
          }),
          data.generated_ms ? el('p', { className: 'muted', style: 'font-size:12px;', textContent: `报告生成时间：${formatMs(data.generated_ms)}` }) : null,
        ]),
        refreshBtn,
      ]),
    ]);

    const table = el('table', { className: 'funnel-table' }, [
      el('thead', {}, [
        el('tr', {}, [
          el('th', { textContent: '阶段' }),
          el('th', { textContent: 'V1 留存数' }),
          el('th', { textContent: 'V2 留存数' }),
          el('th', { textContent: '阶段说明' }),
        ]),
      ]),
      el('tbody', {}, stages.map((st) => el('tr', {}, [
        el('td', {}, [badge(st.stage)]),
        el('td', { textContent: String(st.v1_count ?? '-') }),
        el('td', { textContent: String(st.v2_count ?? '-') }),
        el('td', { textContent: st.note || '' }),
      ]))),
    ]);

    const bodyCard = el('div', { className: 'panel-card' }, [
      stages.length ? table : el('div', { className: 'empty-state', textContent: '尚无已生成的 hindsight 基线报告，请点击「重新计算复盘」或运行 radar hindsight。' }),
    ]);

    const nodes = [header, bodyCard];
    if (traceback.length) {
      nodes.push(el('div', { className: 'panel-card' }, [
        el('h3', { textContent: `热点议题 T+0 回溯明细（${traceback.length}）` }),
        renderTracebackTable(traceback),
      ]));
    }
    container.append(...nodes);
  } catch (err) {
    clearNode(container);
    const retryBtn = el('button', { type: 'button', className: 'btn-primary', textContent: '重试' });
    retryBtn.addEventListener('click', () => renderHindsightView(container, false));
    container.appendChild(el('div', { className: 'empty-state' }, [
      el('p', { textContent: `加载复盘失败：${err.message}` }),
      retryBtn,
    ]));
  }
}
