(() => {
  'use strict';

  // The page only renders the Rust snapshot and sends operator commands.
  // It never talks to Kalshi and never invents a number: null renders as "—".

  const $ = (id) => document.getElementById(id);
  const token = document.querySelector('meta[name="harvest-control-token"]').content;
  let fundsEditing = false;
  let commandError = '';

  document.querySelectorAll('.workspace-tab').forEach((tab) => {
    tab.addEventListener('click', () => {
      document.querySelectorAll('.workspace-tab').forEach((candidate) => {
        const active = candidate === tab;
        candidate.classList.toggle('is-active', active);
        candidate.setAttribute('aria-selected', String(active));
      });
      document.querySelectorAll('.workspace-panel').forEach((panel) => {
        const active = panel.id === `workspace-${tab.dataset.workspace}`;
        panel.classList.toggle('is-active', active);
        panel.hidden = !active;
      });
    });
  });

  async function post(path, body) {
    try {
      const response = await fetch(path, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Harvest-Control-Token': token },
        body: JSON.stringify(body || {}),
      });
      return await response.json();
    } catch (error) {
      return { ok: false, error: `Command failed: ${error}` };
    }
  }

  async function command(path, body) {
    const result = await post(path, body);
    commandError = result.ok ? '' : (result.error || 'Command failed');
    await refresh();
    return result;
  }

  // Manual order: every money number comes from the engine's preview, never from JS.
  const form = () => ({
    ticker: $('mo-ticker').value,
    action: $('mo-action').value,
    outcome: $('mo-outcome').value,
    price: $('mo-price').value.trim(),
    count: $('mo-count').value.trim(),
    taker: $('mo-kind').value === 'taker',
  });
  let previewTimer = null;
  function showPreview(result) {
    const line = $('mo-preview');
    line.textContent = result.ok ? result.message : result.error;
    line.classList.toggle('bad', !result.ok);
  }
  function schedulePreview() {
    clearTimeout(previewTimer);
    previewTimer = setTimeout(async () => {
      const order = form();
      if (!order.ticker || !order.price || !order.count) return;
      showPreview(await post('/api/order/preview', order));
    }, 200);
  }
  ['mo-ticker', 'mo-action', 'mo-outcome', 'mo-price', 'mo-count', 'mo-kind'].forEach((id) => {
    $(id).addEventListener('input', schedulePreview);
    $(id).addEventListener('change', schedulePreview);
  });
  $('mo-send').addEventListener('click', async () => {
    showPreview(await command('/api/order', form()));
  });
  $('am-send').addEventListener('click', async () => {
    const client_id = $('am-order').value;
    if (client_id) await command('/api/order/amend', { client_id, price: $('am-price').value.trim() });
  });
  $('fuse-reset').addEventListener('click', () => command('/api/fuse/reset'));
  $('tr-send').addEventListener('click', async () => {
    const amount = $('tr-amount').value.trim();
    if (!amount) return;
    $('tr-send').disabled = true;
    const result = await command('/api/transfer', { amount });
    if (result.ok) $('tr-amount').value = '';
    setTimeout(() => { $('tr-send').disabled = false; }, 3000);
  });
  $('orders').addEventListener('click', (event) => {
    const button = event.target.closest('button[data-client]');
    if (button) command('/api/order/cancel', { client_id: button.dataset.client });
  });

  // Mode L switch, per-market switches and the loss stop.
  let lossEditing = false;
  $('mode-l-toggle').addEventListener('change', (event) => command('/api/mode-l', { enabled: event.target.checked }));
  $('box-toggle').addEventListener('change', (event) => command('/api/boxes', { enabled: event.target.checked }));
  const loss = $('loss-stop-input');
  loss.addEventListener('focus', () => { lossEditing = true; });
  loss.addEventListener('blur', () => { lossEditing = false; command('/api/loss-stop', { value: loss.value.trim() }); });
  loss.addEventListener('keydown', (event) => { if (event.key === 'Enter') loss.blur(); });
  $('series-toggles').addEventListener('change', (event) => {
    const box = event.target.closest('input[data-series]');
    if (box) command('/api/series', { series: box.dataset.series, enabled: box.checked });
  });
  // PICKUP and SCAN: a switch, per-market switches and three dollar numbers each.
  ['pickup', 'scan'].forEach((option) => {
    $(`${option}-toggle`).addEventListener('change', (event) => command('/api/option/switch', { option, enabled: event.target.checked }));
    $(`${option}-toggles`).addEventListener('change', (event) => {
      const box = event.target.closest('input[data-series]');
      if (box) command('/api/option/market', { option, series: box.dataset.series, enabled: box.checked });
    });
  });
  const moneyEditing = new Set();
  document.querySelectorAll('input[data-option-money]').forEach((input) => {
    const [option, field] = input.dataset.optionMoney.split(':');
    input.addEventListener('focus', () => moneyEditing.add(input.id));
    input.addEventListener('blur', () => {
      moneyEditing.delete(input.id);
      // Only a changed number is sent (leaving the field untouched sets nothing) — or
      // the same number on Enter: entering ALLOCATED again restarts a loss count that
      // never started or is too old to read back.
      const entered = input.dataset.entered === '1';
      delete input.dataset.entered;
      if (entered || input.value.trim() !== (input.dataset.shown || '')) command('/api/option/money', { option, field, value: input.value.trim() });
    });
    input.addEventListener('keydown', (event) => {
      if (event.key !== 'Enter') return;
      input.dataset.entered = '1';
      input.blur();
    });
  });
  function showMoney(id, value) {
    const input = $(id);
    const shown = !value || Number(value) === 0 ? '' : value;
    input.dataset.shown = shown;
    if (!moneyEditing.has(id) && input.value !== shown) input.value = shown;
  }
  function renderToggles(toggles, hostId = 'series-toggles') {
    const host = $(hostId);
    const wanted = toggles.map((toggle) => `${toggle.series}:${toggle.enabled}`).join(',');
    if (host.dataset.items === wanted) return;
    host.dataset.items = wanted;
    host.replaceChildren(...toggles.map((toggle) => {
      const label = document.createElement('label');
      const box = document.createElement('input');
      box.type = 'checkbox';
      box.checked = toggle.enabled;
      box.dataset.series = toggle.series;
      label.append(box, ` ${toggle.label}`);
      return label;
    }));
  }

  // Keeps a <select>'s options in sync without losing the operator's choice.
  function syncOptions(select, items) {
    const current = select.value;
    const wanted = items.map((item) => `${item.value}|${item.label}`).join('\n');
    if (select.dataset.items === wanted) return;
    select.dataset.items = wanted;
    select.replaceChildren(...items.map((item) => new Option(item.label, item.value)));
    if (items.some((item) => item.value === current)) select.value = current;
    else schedulePreview();
  }

  $('toggle').addEventListener('click', () => {
    const on = $('toggle').getAttribute('aria-pressed') === 'true';
    command(on ? '/api/off' : '/api/on');
  });
  $('safe-stop').addEventListener('click', () => command('/api/safe-stop'));
  $('kill').addEventListener('click', () => command('/api/kill'));
  $('clear-kill').addEventListener('click', () => command('/api/clear-kill'));

  const funds = $('funds-input');
  const saveFunds = () => {
    fundsEditing = false;
    if (funds.value.trim() !== '') command('/api/funds', { value: funds.value.trim() });
  };
  funds.addEventListener('focus', () => { fundsEditing = true; });
  funds.addEventListener('blur', saveFunds);
  funds.addEventListener('keydown', (event) => { if (event.key === 'Enter') funds.blur(); });

  function render(s) {
    document.querySelectorAll('[data-bind]').forEach((element) => {
      const value = s[element.dataset.bind];
      element.textContent = value == null || value === '' ? '—' : String(value);
    });

    const on = s.mode === 'ON';
    document.body.classList.toggle('killed', s.kill);
    document.body.classList.toggle('live', on && !s.kill);
    $('toggle').setAttribute('aria-pressed', String(on));
    $('toggle-label').textContent = on ? 'ON' : 'OFF';
    $('toggle').disabled = s.kill;
    $('runtime').textContent = s.kill ? 'KILL' : s.mode;
    $('runtime').className = `status-badge ${s.kill ? 'faulted' : on ? 'tradingon' : 'readyoff'}`;
    $('engine-dot').className = `pulse-dot ${on && !s.kill ? 'live' : 'ready'}`;
    $('kill').hidden = s.kill;
    $('clear-kill').hidden = !s.kill;
    $('rail-credentials').className = `mono ${s.credentials_short === 'ACCEPTED' ? 'permitted' : 'refused'}`;

    if (!fundsEditing) funds.value = (s.funds || '').replace('$', '');

    const error = $('command-error');
    error.hidden = commandError === '';
    error.textContent = commandError;

    renderRows('markets', 'market-row', s.markets);
    renderRows('settlements', 'settle-row', s.settlements, 'No window has closed since start.');
    renderRows('sources', 'source-row', s.sources);
    renderRows('orders', 'order-row', s.orders, 'No orders yet.');
    renderRows('fills', 'fill-row', s.fills, 'No fills since start.');
    renderRows('positions', 'position-row', s.positions, 'No positions.');
    renderRows('locks', 'lock-row', s.locks, 'No market is in its final two minutes.');
    renderRows('lock-math', 'lock-math-row', s.locks, 'No market is in its final two minutes.');
    renderRows('decisions', 'decision-row', s.decisions, 'No would-fire decision yet.');
    renderRows('gates', 'gate-row', s.gates, 'Nothing evaluated yet.');
    renderRows('buffers', 'buffer-row', s.buffers);
    $('mode-l-toggle').checked = s.mode_l_enabled;
    $('box-toggle').checked = s.box_enabled;
    $('box-chip').className = `state-chip mono ${s.box_state === 'LIVE' ? 'live' : s.box_state === 'KILL' ? 'fault' : 'stale'}`;
    renderRows('box-rows', 'box-row', s.box_rows, 'No 15-minute market closing on the hour is open.');
    renderRows('box-trades', 'box-trade-row', s.box_trades, 'No box yet.');
    $('mode-l-chip').className = `state-chip mono ${s.mode_l_state === 'LIVE' ? 'live' : s.mode_l_state === 'KILL' ? 'fault' : 'stale'}`;
    renderToggles(s.series_toggles);
    const chip = (state) => `state-chip mono ${state === 'LIVE' ? 'live' : state === 'KILL' ? 'fault' : 'stale'}`;
    $('pickup-toggle').checked = s.pickup_enabled;
    $('pickup-chip').className = chip(s.pickup_state);
    renderToggles(s.pickup_toggles, 'pickup-toggles');
    showMoney('pickup-allocated', s.pickup_allocated);
    showMoney('pickup-per-order', s.pickup_per_order);
    showMoney('pickup-loss-stop', s.pickup_loss_stop);
    renderRows('pickup-rows', 'pickup-row', s.pickup_rows, 'No market is in its final two minutes.');
    renderRows('pickup-decisions', 'pickup-decision-row', s.pickup_decisions, 'No PICKUP order yet, live or shadow.');
    $('scan-toggle').checked = s.scan_enabled;
    $('scan-chip').className = chip(s.scan_state);
    renderToggles(s.scan_toggles, 'scan-toggles');
    showMoney('scan-allocated', s.scan_allocated);
    showMoney('scan-per-event', s.scan_per_event);
    showMoney('scan-loss-stop', s.scan_loss_stop);
    renderRows('scan-rows', 'scan-row', s.scan_rows, 'No hourly close has its contracts listed yet.');
    renderRows('scan-trades', 'scan-trade-row', s.scan_trades, 'No pair yet, live or shadow.');
    if (!lossEditing) $('loss-stop-input').value = s.loss_stop === 'off' ? '' : s.loss_stop.replace('$', '');
    $('exchange-banner').hidden = !s.exchange_paused;
    $('recon-chip').className = `state-chip mono ${s.reconciliation_ok ? 'ready' : 'stale'}`;
    syncOptions($('mo-ticker'), s.live_tickers.map((ticker) => ({ value: ticker, label: ticker })));
    syncOptions($('am-order'), s.orders.filter((order) => order.can_amend)
      .map((order) => ({ value: order.client_id, label: `${order.ticker} · ${order.order}` })));

    const list = $('events');
    list.replaceChildren(...(s.events.length ? s.events : [{ at_ms: Date.now(), text: 'No events yet.' }]).map((event) => {
      const item = document.createElement('li');
      item.textContent = `${new Date(event.at_ms).toLocaleTimeString()}  ${event.text}`;
      item.title = item.textContent;
      return item;
    }));
  }

  // Table rows come from snapshot arrays; each <td data-col> names a row field.
  function renderRows(bodyId, templateId, rows, empty) {
    const body = $(bodyId);
    const template = $(templateId).content.firstElementChild;
    if (!rows.length && empty) {
      const row = document.createElement('tr');
      const cell = document.createElement('td');
      cell.colSpan = template.children.length;
      cell.className = 'empty-cell';
      cell.textContent = empty;
      row.appendChild(cell);
      body.replaceChildren(row);
      return;
    }
    while (body.children.length > rows.length) body.lastElementChild.remove();
    while (body.children.length < rows.length) body.appendChild(template.cloneNode(true));
    rows.forEach((data, index) => {
      const row = body.children[index];
      if (row.children.length !== template.children.length) row.replaceWith(template.cloneNode(true));
      const target = body.children[index];
      target.className = `tone-${data.tone || 'none'}`;
      target.querySelectorAll('[data-col]').forEach((cell) => {
        const value = data[cell.dataset.col];
        const text = value == null || value === '' ? '—' : String(value);
        if (cell.textContent !== text) cell.textContent = text;
        cell.title = text;
      });
      const action = target.querySelector('[data-action="cancel"]');
      if (action) {
        const wanted = data.can_cancel ? data.client_id : '';
        if (action.dataset.client !== wanted) {
          action.dataset.client = wanted;
          action.replaceChildren();
          if (wanted) {
            const button = document.createElement('button');
            button.type = 'button';
            button.className = 'row-cancel';
            button.dataset.client = wanted;
            button.textContent = 'CANCEL';
            action.appendChild(button);
          }
        }
      }
    });
  }

  async function refresh() {
    try {
      const response = await fetch('/api/snapshot', { cache: 'no-store' });
      render(await response.json());
    } catch (error) {
      $('command-error').hidden = false;
      $('command-error').textContent = `Lost contact with the engine: ${error}`;
    }
  }

  refresh();
  setInterval(refresh, 250);
})();
