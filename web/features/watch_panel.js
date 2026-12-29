import { api } from '../api/client.js';
import { badge, clearNode, el, formatMs } from '../ui/components.js';

export async function renderWatchPanel(container) {
  clearNode(container);

  const formCard = el('div', { className: 'panel-card' }, [
    el('h2', { textContent: '短期盯梢任务（Watch Tasks）' }),
    el('p', {
      className: 'muted',
      textContent: '仅做明确 TTL 期限追踪，到期自动退出且永不污染长期偏好；缺失参数保持 unknown，禁止脑补。',
    }),
  ]);

  const form = el('form', { className: 'watch-form' });
  const targetInput = el('input', { type: 'text', placeholder: '任务标识 (如 mac_mini_m4)', required: true });
  const queryInput = el('input', { type: 'text', placeholder: '盯梢条件 (如 16G+256G 到货低于 3500)', required: true });
  const daysInput = el('input', { type: 'number', min: '1', max: '30', value: '7' });
  const submitBtn = el('button', { type: 'submit', className: 'btn-primary', textContent: '新增盯梢' });
  const statusEl = el('div', { className: 'settings-status', style: 'margin-top:4px;' });
  form.append(targetInput, queryInput, daysInput, submitBtn);
  formCard.append(form, statusEl);

  const listCard = el('div', { className: 'panel-card' }, [
    el('h3', { textContent: '活跃盯梢列表' }),
    el('div', { id: 'watch-list-body', className: 'hit-list muted', textContent: '加载中…' }),
  ]);

  container.append(formCard, listCard);

  async function refreshList() {
    const bodyEl = listCard.querySelector('#watch-list-body');
    try {
      const data = await api.getWatches();
      clearNode(bodyEl);
      const watches = Array.isArray(data.watches) ? data.watches : [];
      if (watches.length === 0) {
        bodyEl.appendChild(el('div', { className: 'empty-state', textContent: '暂无活跃 Watch Task。' }));
        return;
      }
      watches.forEach((w) => {
        const val = w.value || {};
        const matchCount = Number(w.match_count) || 0;
        const recent = Array.isArray(w.recent_matches) ? w.recent_matches : [];

        const stopBtn = el('button', { type: 'button', className: 'btn-danger-ghost', textContent: '停止盯梢' });
        stopBtn.addEventListener('click', async () => {
          stopBtn.disabled = true;
          stopBtn.textContent = '停止中…';
          try {
            await api.deleteIntent(w.i);
            statusEl.textContent = `已停止盯梢：${w.target}`;
            statusEl.className = 'settings-status is-ok';
            await refreshList();
          } catch (err) {
            stopBtn.disabled = false;
            stopBtn.textContent = '停止盯梢';
            statusEl.textContent = `停止失败：${err.message}`;
            statusEl.className = 'settings-status is-err';
          }
        });

        const matchesBlock = recent.length
          ? el('details', { className: 'stmt-details' }, [
            el('summary', { textContent: `最近命中（${recent.length} 条）` }),
            el('ul', { className: 'statement-list' }, recent.map((m) => {
              const reason = String(m.rationale || m.reason || m.note || m.summary || '命中盯梢条件');
              const ts = m.at_ms ?? m.matched_ms ?? m.created_ms;
              return el('li', { className: 'statement-item' }, [
                el('div', { textContent: reason }),
                ts ? el('div', { className: 'muted', style: 'font-size:12px;margin-top:2px;', textContent: formatMs(ts) }) : null,
              ]);
            })),
          ])
          : null;

        bodyEl.appendChild(
          el('div', { className: 'citation-block' }, [
            el('div', { style: 'display:flex;justify-content:space-between;align-items:flex-start;gap:8px;flex-wrap:wrap;margin-bottom:6px;' }, [
              el('div', { className: 'citation-meta', style: 'margin-bottom:0;' }, [
                badge(w.target),
                badge(`intent#${w.i}`),
                badge(`命中 ${matchCount}`, matchCount > 0 ? 'badge-ok' : ''),
                badge(`到期: ${formatMs(w.expires_ms)}`),
              ]),
              stopBtn,
            ]),
            el('div', { textContent: val.query || val.criteria || JSON.stringify(val) }),
            matchesBlock,
          ]),
        );
      });
    } catch (err) {
      clearNode(bodyEl);
      bodyEl.textContent = `加载失败：${err.message}`;
    }
  }

  form.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    submitBtn.disabled = true;
    try {
      await api.createWatch({
        target: targetInput.value.trim(),
        query: queryInput.value.trim(),
        expires_days: Number(daysInput.value) || 7,
      });
      targetInput.value = '';
      queryInput.value = '';
      statusEl.textContent = '盯梢已创建';
      statusEl.className = 'settings-status is-ok';
      await refreshList();
    } catch (err) {
      statusEl.textContent = `创建盯梢失败：${err.message}`;
      statusEl.className = 'settings-status is-err';
    } finally {
      submitBtn.disabled = false;
    }
  });

  await refreshList();
}
