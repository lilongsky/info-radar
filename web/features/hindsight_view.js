import { api } from '../api/client.js';
import { badge, clearNode, el } from '../ui/components.js';

export async function renderHindsightView(container) {
  clearNode(container);
  container.appendChild(el('div', { className: 'empty-state', textContent: '正在加载 7 阶段跨代漏报漏斗…' }));

  try {
    const data = await api.getHindsight();
    clearNode(container);

    const stages = Array.isArray(data.stages) ? data.stages : [];
    const header = el('div', { className: 'panel-card' }, [
      el('h2', { textContent: 'V1 vs V2 跨代事后回溯漏斗（7-Stage Hindsight Funnel）' }),
      el('p', {
        className: 'muted',
        textContent: data.summary || '基于 T+3d/7d 爆发议题倒查 T+0d 采到却漏报的精确失守阶段（只读评测，绝不自动回写线上一级阈值）。',
      }),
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
      el(
        'tbody',
        {},
        stages.map((st) =>
          el('tr', {}, [
            el('td', {}, [badge(st.stage)]),
            el('td', { textContent: String(st.v1_count ?? '-') }),
            el('td', { textContent: String(st.v2_count ?? '-') }),
            el('td', { textContent: st.note || '' }),
          ]),
        ),
      ),
    ]);

    const bodyCard = el('div', { className: 'panel-card' }, [
      stages.length
        ? table
        : el('div', { className: 'empty-state', textContent: '尚无已生成的 hindsight 基线报告，请先运行 radar hindsight。' }),
    ]);

    container.append(header, bodyCard);
  } catch (err) {
    clearNode(container);
    container.appendChild(el('div', { className: 'empty-state', textContent: `加载复盘失败：${err.message}` }));
  }
}
