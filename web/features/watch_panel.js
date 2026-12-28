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
  form.append(targetInput, queryInput, daysInput, submitBtn);
  formCard.appendChild(form);

  const listCard = el('div', { className: 'panel-card' }, [
    el('h3', { textContent: '活跃盯梢列表' }),
    el('div', { id: 'watch-list-body', className: 'muted', textContent: '加载中…' }),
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
        bodyEl.appendChild(
          el('div', { className: 'citation-block' }, [
            el('div', { className: 'citation-meta' }, [
              badge(w.target),
              badge(`intent#${w.i}`),
              badge(`到期: ${formatMs(w.expires_ms)}`),
            ]),
            el('div', { textContent: val.query || val.criteria || JSON.stringify(val) }),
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
      await refreshList();
    } catch (err) {
      alert(`创建盯梢失败：${err.message}`);
    } finally {
      submitBtn.disabled = false;
    }
  });

  await refreshList();
}
