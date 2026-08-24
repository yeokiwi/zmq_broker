/*
 * Dashboard for the Elmo Platinum ZeroMQ broker.
 *
 * Status arrives over a WebSocket (`/ws`) as the broker receives it from the
 * devices; commands go back over plain HTTP.  No build step, no dependencies.
 *
 * Status messages land twice a second, so the DOM is built once per device and
 * then patched in place - rebuilding it on every message would fight the user's
 * scroll position, focus and the chart's hover.
 */

'use strict';

const state = {
  config: null,
  devices: new Map(),      // device_id -> snapshot
  histories: new Map(),    // device_id -> [{t, actualvelocity, ...}]
  cards: new Map(),        // device_id -> {root, refs}
  selected: null,
  chartView: 'chart',      // 'chart' | 'table'
  windowSeconds: 60,
  // Sample timestamps come from the broker's clock; keep the offset so the
  // chart's window is anchored to it and a silent device's trace visibly
  // scrolls off to the left instead of sticking to 'now'.
  clockOffset: 0,
};

const el = {
  grid: document.getElementById('grid'),
  empty: document.getElementById('empty'),
  emptyEndpoint: document.getElementById('empty-endpoint'),
  detail: document.getElementById('detail'),
  endpoint: document.getElementById('endpoint'),
  deviceCount: document.getElementById('device-count'),
  linkState: document.getElementById('link-state'),
  linkText: document.getElementById('link-text'),
  compatBadge: document.getElementById('compat-badge'),
  readonlyBadge: document.getElementById('readonly-badge'),
  readonlyNotice: document.getElementById('readonly-notice'),
  safety: document.getElementById('safety'),
  confirm: document.getElementById('confirm'),
  confirmTitle: document.getElementById('confirm-title'),
  confirmBody: document.getElementById('confirm-body'),
  confirmOk: document.getElementById('confirm-ok'),
  toasts: document.getElementById('toasts'),
};

/* ------------------------------------------------------------ utilities */

const SEVERITY_ICON = {
  live: '●',           // filled circle
  transitional: '◐',   // half circle
  warning: '▲',        // triangle
  fault: '✖',          // cross
  idle: '○',           // hollow circle
  unknown: '?',
};

function text(tag, className, content) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (content !== undefined && content !== null) node.textContent = String(content);
  return node;
}

function formatAge(seconds) {
  if (!isFinite(seconds) || seconds < 0) return '—';
  if (seconds < 1) return `${Math.round(seconds * 1000)} ms ago`;
  if (seconds < 60) return `${seconds.toFixed(1)} s ago`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes} min ago`;
  return `${Math.floor(minutes / 60)} h ago`;
}

function formatDuration(seconds) {
  seconds = Math.max(0, Math.floor(Number(seconds) || 0));
  const h = Math.floor(seconds / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  const s = seconds % 60;
  if (h) return `${h}h ${String(m).padStart(2, '0')}m`;
  if (m) return `${m}m ${String(s).padStart(2, '0')}s`;
  return `${s}s`;
}

function formatClock(epochSeconds) {
  return new Date(epochSeconds * 1000).toLocaleTimeString([], { hour12: false });
}

function hex16(value) {
  return `0x${(Number(value) & 0xFFFF).toString(16).toUpperCase().padStart(4, '0')}`;
}

function brokerNow() {
  return Date.now() / 1000 + state.clockOffset;
}

function cssVar(name) {
  return getComputedStyle(document.body).getPropertyValue(name).trim();
}

function toast(message, kind) {
  const node = text('div', `toast ${kind || ''}`, message);
  el.toasts.appendChild(node);
  setTimeout(() => node.remove(), 6000);
}

/* ---------------------------------------------------------------- pills */

function buildPill() {
  const pill = text('span', 'pill');
  const icon = text('span', 'icon');
  const label = text('span');
  pill.append(icon, label);
  return { root: pill, icon, label };
}

function setPill(pill, label, severity) {
  const sev = severity || 'unknown';
  pill.root.className = `pill sev-${sev}`;
  pill.icon.textContent = SEVERITY_ICON[sev] || SEVERITY_ICON.unknown;
  pill.label.textContent = label || 'Unknown';
}

function buildStat(label) {
  const root = text('div', 'stat');
  const value = text('div', 'value');
  root.append(text('div', 'label', label), value);
  return { root, value };
}

/* ----------------------------------------------------------------- cards */

function buildCard(deviceId) {
  const root = document.createElement('button');
  root.type = 'button';
  root.className = 'card';
  root.dataset.deviceId = deviceId;
  root.addEventListener('click', () => selectDevice(deviceId));

  const name = text('div', 'card-name');
  const identity = text('div', 'card-sub');
  const masterPill = buildPill();

  const head = text('div', 'card-head');
  const names = text('div');
  names.append(name, identity);
  head.append(names, masterPill.root);

  const drivePill = buildPill();
  const armBadge = text('span', 'arm-badge');
  const armIcon = text('span', 'icon');
  const armLabel = text('span');
  armBadge.append(armIcon, armLabel);
  const staleBadge = text('span', 'arm-badge', 'no status');
  staleBadge.hidden = true;

  const states = text('div', 'state-row');
  states.append(drivePill.root, armBadge, staleBadge);

  const statusword = buildStat('Statusword');
  const controlword = buildStat('Controlword');
  const velocity = buildStat('Velocity');
  const wkc = buildStat('WKC');
  const stats = text('div', 'stats');
  stats.append(statusword.root, controlword.root, velocity.root, wkc.root);

  const error = text('div', 'card-error');
  error.hidden = true;
  const mismatch = text('div', 'card-error');
  mismatch.hidden = true;

  const age = text('span');
  const count = text('span');
  const foot = text('div', 'card-foot');
  foot.append(age, count);

  root.append(head, states, stats, error, mismatch, foot);

  return {
    root,
    refs: { name, identity, masterPill, drivePill, armBadge, armIcon, armLabel,
            staleBadge, statusword, controlword, velocity, wkc, error, mismatch,
            age, count },
  };
}

function updateCard(card, device) {
  const status = device.status || {};
  const decoded = device.decoded || {};
  const r = card.refs;

  card.root.classList.toggle('stale', Boolean(device.stale));
  card.root.classList.toggle('selected', state.selected === device.device_id);
  card.root.setAttribute('aria-pressed', String(state.selected === device.device_id));

  r.name.textContent = device.label;
  r.identity.textContent = decoded.identification || 'no slave identified';
  setPill(r.masterPill, status.state, decoded.master_severity);
  setPill(r.drivePill, status.drivestate, decoded.drive_severity);

  const armed = Boolean(status.armed);
  r.armBadge.className = `arm-badge${armed ? ' armed' : ''}`;
  r.armIcon.textContent = armed ? '⚡' : '○';
  r.armLabel.textContent = armed ? 'armed' : 'disarmed';
  r.staleBadge.hidden = !device.stale;

  r.statusword.value.textContent = decoded.statusword_hex || '—';
  r.controlword.value.textContent = decoded.controlword_hex || '—';
  r.velocity.value.textContent = String(status.actualvelocity ?? 0);

  const expected = status.expectedwkc ?? 0;
  r.wkc.value.textContent = `${status.wkc ?? 0}/${expected}`;
  r.wkc.value.classList.toggle('bad', expected > 0 && status.wkc !== expected);

  r.error.hidden = !status.error;
  r.error.textContent = status.error || '';

  r.mismatch.hidden = !decoded.state_mismatch;
  if (decoded.state_mismatch) {
    r.mismatch.textContent =
      `Statusword decodes to "${decoded.statusword_state}", but the device reports ` +
      `"${status.drivestate}".`;
  }

  r.age.textContent = formatAge(device.age);
  r.count.textContent = `${device.message_count} msg`;
}

function renderGrid() {
  const devices = [...state.devices.values()];
  el.empty.hidden = devices.length > 0;
  el.deviceCount.textContent = String(devices.length);

  const seen = new Set();
  for (const device of devices) {
    seen.add(device.device_id);
    let card = state.cards.get(device.device_id);
    if (!card) {
      card = buildCard(device.device_id);
      state.cards.set(device.device_id, card);
      el.grid.appendChild(card.root);
    }
    updateCard(card, device);
  }

  for (const [deviceId, card] of state.cards) {
    if (!seen.has(deviceId)) {
      card.root.remove();
      state.cards.delete(deviceId);
    }
  }
}

/* ----------------------------------------------------------------- chart */

/**
 * One persistent canvas, reused across devices and re-renders, so the hover
 * layer and the resize observer survive a status update.
 */
const chart = (() => {
  const wrap = text('div', 'chart-wrap');
  const canvas = document.createElement('canvas');
  canvas.className = 'chart';
  canvas.setAttribute('role', 'img');
  canvas.setAttribute(
    'aria-label',
    'Line chart of the drive’s actual velocity in counts per second over the ' +
    'last minute. Switch to the table view for the underlying samples.',
  );
  const tooltip = text('div', 'tooltip');
  wrap.append(canvas, tooltip);

  let samples = [];
  let hover = null;

  const draw = () => paint(canvas, tooltip, samples, hover);

  new ResizeObserver(draw).observe(canvas);

  canvas.addEventListener('pointermove', (event) => {
    const rect = canvas.getBoundingClientRect();
    hover = { x: event.clientX - rect.left, y: event.clientY - rect.top };
    draw();
  });
  canvas.addEventListener('pointerleave', () => {
    hover = null;
    draw();
  });

  // The palette has selected light and dark steps; follow the OS setting.
  if (window.matchMedia) {
    window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', draw);
  }

  // Redraw on a timer as well: the window is anchored to wall-clock time, so
  // the trace has to keep scrolling even when no new samples arrive.
  setInterval(() => { if (wrap.isConnected) draw(); }, 1000);

  return {
    root: wrap,
    update(history) {
      samples = history || [];
      draw();
    },
  };
})();

function niceStep(range) {
  const rough = range / 4;
  const magnitude = Math.pow(10, Math.floor(Math.log10(Math.max(rough, 1e-9))));
  for (const factor of [1, 2, 5, 10]) {
    if (magnitude * factor >= rough) return magnitude * factor;
  }
  return magnitude * 10;
}

function paint(canvas, tooltip, history, hover) {
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  if (!width || !height) return;

  canvas.width = Math.round(width * dpr);
  canvas.height = Math.round(height * dpr);
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, width, height);

  const ink = cssVar('--ink');
  const inkMuted = cssVar('--ink-muted');
  const grid = cssVar('--grid');
  const axis = cssVar('--axis');
  const series = cssVar('--series-1');
  const surface = cssVar('--surface');

  const pad = { left: 48, right: 16, top: 14, bottom: 22 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;
  if (plotW <= 0 || plotH <= 0) return;

  const now = brokerNow();
  const tMin = now - state.windowSeconds;
  const samples = history.filter((sample) => sample.t >= tMin);

  // Symmetric around zero: what matters about this signal is which side of
  // standstill it sits on, and the sample never commands motion.
  let peak = 5;
  for (const sample of samples) peak = Math.max(peak, Math.abs(sample.actualvelocity));
  const step = niceStep(peak * 2);
  const yMax = Math.ceil(peak / step) * step || step;

  const xOf = (t) => pad.left + ((t - tMin) / state.windowSeconds) * plotW;
  const yOf = (v) => pad.top + plotH / 2 - (v / yMax) * (plotH / 2);

  /* recessive grid, muted labels */
  ctx.font = '11px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace';
  ctx.textAlign = 'right';
  ctx.textBaseline = 'middle';
  ctx.lineWidth = 1;

  for (let value = -yMax; value <= yMax + 1e-9; value += step) {
    const y = Math.round(yOf(value)) + 0.5;
    ctx.strokeStyle = value === 0 ? axis : grid;
    ctx.beginPath();
    ctx.moveTo(pad.left, y);
    ctx.lineTo(pad.left + plotW, y);
    ctx.stroke();

    ctx.fillStyle = inkMuted;
    ctx.fillText(String(Math.round(value)), pad.left - 8, y);
  }

  ctx.textAlign = 'center';
  ctx.textBaseline = 'top';
  for (const offset of [state.windowSeconds, state.windowSeconds / 2, 0]) {
    ctx.fillStyle = inkMuted;
    ctx.fillText(offset === 0 ? 'now' : `-${Math.round(offset)}s`,
                 xOf(now - offset), pad.top + plotH + 6);
  }

  if (samples.length === 0) {
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    ctx.font = '12px system-ui, sans-serif';
    const message = history.length
      ? `no status in the last ${state.windowSeconds} s`
      : 'waiting for samples…';

    // Knock the zero gridline out from behind the message.
    const metrics = ctx.measureText(message);
    ctx.fillStyle = surface;
    ctx.fillRect(pad.left + plotW / 2 - metrics.width / 2 - 8,
                 pad.top + plotH / 2 - 9, metrics.width + 16, 18);

    ctx.fillStyle = inkMuted;
    ctx.fillText(message, pad.left + plotW / 2, pad.top + plotH / 2);
    tooltip.classList.remove('visible');
    return;
  }

  /* the series: one 2px line, so no legend is needed - the title names it */
  ctx.strokeStyle = series;
  ctx.lineWidth = 2;
  ctx.lineJoin = 'round';
  ctx.lineCap = 'round';
  ctx.beginPath();
  samples.forEach((sample, index) => {
    const x = xOf(sample.t);
    const y = yOf(sample.actualvelocity);
    if (index === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();

  /* the latest sample, direct-labelled - never a number on every point */
  const last = samples[samples.length - 1];
  const lastX = xOf(last.t);
  const lastY = yOf(last.actualvelocity);

  ctx.beginPath();
  ctx.arc(lastX, lastY, 4, 0, Math.PI * 2);
  ctx.fillStyle = series;
  ctx.fill();
  ctx.lineWidth = 2;
  ctx.strokeStyle = surface;
  ctx.stroke();

  ctx.font = '600 12px system-ui, sans-serif';
  ctx.fillStyle = ink;                       // value text wears an ink token
  ctx.textBaseline = 'bottom';
  ctx.textAlign = lastX > pad.left + plotW - 44 ? 'right' : 'left';
  ctx.fillText(String(last.actualvelocity),
               ctx.textAlign === 'right' ? lastX - 8 : lastX + 8, lastY - 6);

  /* hover crosshair and tooltip */
  if (!hover) {
    tooltip.classList.remove('visible');
    return;
  }

  let nearest = samples[0];
  let bestDistance = Infinity;
  for (const sample of samples) {
    const distance = Math.abs(xOf(sample.t) - hover.x);
    if (distance < bestDistance) {
      bestDistance = distance;
      nearest = sample;
    }
  }

  if (bestDistance > 40) {
    tooltip.classList.remove('visible');
    return;
  }

  const hx = Math.round(xOf(nearest.t)) + 0.5;
  ctx.strokeStyle = axis;
  ctx.lineWidth = 1;
  ctx.beginPath();
  ctx.moveTo(hx, pad.top);
  ctx.lineTo(hx, pad.top + plotH);
  ctx.stroke();

  ctx.beginPath();
  ctx.arc(xOf(nearest.t), yOf(nearest.actualvelocity), 4, 0, Math.PI * 2);
  ctx.fillStyle = series;
  ctx.fill();
  ctx.lineWidth = 2;
  ctx.strokeStyle = surface;
  ctx.stroke();

  tooltip.replaceChildren(
    text('span', 't-label', `${formatClock(nearest.t)}  `),
    text('span', null, `${nearest.actualvelocity} counts/s`),
  );
  tooltip.style.left = `${xOf(nearest.t)}px`;
  tooltip.style.top = `${yOf(nearest.actualvelocity)}px`;
  tooltip.classList.add('visible');
}

/* ---------------------------------------------------------------- detail */

/** Rows of the "Reported status" table, in the order the device sends them. */
const FIELD_ROWS = [
  ['EtherCAT master state', (s) => s.status.state || '—'],
  ['Drive state (CiA 402)', (s) => s.status.drivestate || '—'],
  ['Armed', (s) => (s.status.armed ? 'yes' : 'no')],
  ['Statusword', (s) => s.decoded.statusword_hex, (s) => `(${s.status.statusword ?? 0})`],
  ['Controlword', (s) => s.decoded.controlword_hex, (s) => `(${s.status.controlword ?? 0})`],
  ['Velocity actual', (s) => `${s.status.actualvelocity ?? 0}`, () => 'counts/s'],
  ['Velocity target', (s) => `${s.status.targetvelocity ?? 0}`, () => 'counts/s'],
  ['Interface', (s) => s.status.interface || '—'],
  ['MAC address', (s) => s.status.mac || '—'],
  ['Link', (s) => (s.status.linkup ? 'up' : 'down'), (s) => s.status.linkspeed || ''],
  ['Slave found', (s) => (s.status.slavefound ? 'yes' : 'no')],
  ['Slave name', (s) => s.status.slavename || '—'],
  ['Vendor ID', (s) => s.decoded.vendor_hex],
  ['Product code', (s) => s.decoded.product_hex],
  ['Identified as', (s) => s.decoded.identification || '—'],
  ['Working counter', (s) => `${s.status.wkc ?? 0} of ${s.status.expectedwkc ?? 0}`],
  ['WKC errors', (s) => `${s.status.wkcerrors ?? 0}`],
  ['Cycle time', (s) => `${s.status.cycletime ?? 0}`, () => 'us'],
  ['Cycles', (s) => `${s.status.cycles ?? 0}`],
  ['Operational for', (s) => formatDuration(s.status.opseconds)],
  ['Last error', (s) => s.status.error || 'none'],
  ['Status parse error', (s) => s.status.parse_error || '—'],
  ['ZMTP identity', (s) => s.device_id],
  ['Connected since', (s) => formatClock(s.first_seen)],
  ['Status messages', (s) => `${s.message_count}`],
  ['Last status', (s) => formatAge(s.age)],
];

let detail = null;   // {deviceId, view, refs}

function buildBitGrid() {
  return text('div', 'bits');
}

function fillBitGrid(container, bits, alarmLabels) {
  container.replaceChildren();
  for (const entry of bits || []) {
    const alarm = alarmLabels.includes(entry.label);
    const node = text('div', `bit${entry.set ? ' set' : ''}${alarm ? ' alarm' : ''}`);
    node.append(text('span', 'num', entry.bit), text('span', 'led'),
                text('span', null, entry.label));
    container.appendChild(node);
  }
}

function buildDetail(device) {
  el.detail.replaceChildren();

  const head = text('div', 'detail-head');
  const title = text('h2', null, device.label);
  const drivePill = buildPill();

  const controls = text('div', 'controls');
  const startButton = text('button', 'action arm', 'Start (arm)');
  const stopButton = text('button', 'action disarm', 'Stop (disarm)');
  const note = text('span', 'control-note');
  controls.append(startButton, stopButton, note);
  head.append(title, drivePill.root, controls);

  startButton.addEventListener('click', () => {
    const current = state.devices.get(device.device_id);
    if (current) confirmStart(current);
  });
  stopButton.addEventListener('click', () => sendCommand(device.device_id, 'stop'));

  /* left panel: chart, then the two CiA 402 words */
  const left = text('div', 'panel');

  const chartHead = text('div', 'chart-head');
  chartHead.appendChild(text('span', 'chart-title',
    'Velocity actual value (0x606C), counts/s'));
  const toggle = text('button', 'ghost',
    state.chartView === 'chart' ? 'Table view' : 'Chart view');
  toggle.setAttribute('aria-pressed', String(state.chartView === 'table'));
  toggle.addEventListener('click', () => {
    state.chartView = state.chartView === 'chart' ? 'table' : 'chart';
    detail = null;                            // the panel swaps chart for table
    renderDetail();
  });
  chartHead.appendChild(toggle);
  left.appendChild(chartHead);
  left.appendChild(text('div', 'chart-sub',
    `Target velocity is always 0 in this sample. Last ${state.windowSeconds} s.`));

  const historyTable = text('div', 'scroll');
  if (state.chartView === 'chart') left.appendChild(chart.root);
  else left.appendChild(historyTable);

  const statuswordSub = text('div', 'subhead');
  const statuswordBits = buildBitGrid();
  left.append(text('h3', null, 'Statusword 0x6041'), statuswordSub, statuswordBits);

  const controlwordSub = text('div', 'subhead');
  const controlwordBits = buildBitGrid();
  left.append(text('h3', null, 'Controlword 0x6040'), controlwordSub, controlwordBits);

  /* right panel: every field the device reported, plus the command log */
  const right = text('div', 'panel');
  right.appendChild(text('h3', null, 'Reported status'));

  const scroll = text('div', 'scroll');
  const table = document.createElement('table');
  table.className = 'fields';

  const fieldCells = FIELD_ROWS.map(([label]) => {
    const row = document.createElement('tr');
    row.appendChild(text('th', null, label));
    const cell = document.createElement('td');
    const value = text('span');
    const annot = text('span', 'annot');
    cell.append(value, document.createTextNode(' '), annot);
    row.appendChild(cell);
    table.appendChild(row);
    return { row, value, annot };
  });

  scroll.appendChild(table);
  right.appendChild(scroll);

  const commandHeading = text('h3', null, 'Commands sent');
  const commandTable = document.createElement('table');
  commandTable.className = 'fields';
  right.append(commandHeading, commandTable);

  const body = text('div', 'detail-body');
  body.append(left, right);
  el.detail.append(head, body);

  detail = {
    deviceId: device.device_id,
    view: state.chartView,
    refs: { title, drivePill, startButton, stopButton, note, historyTable,
            statuswordSub, statuswordBits, controlwordSub, controlwordBits,
            fieldCells, commandHeading, commandTable },
  };
}

function updateDetail(device) {
  const r = detail.refs;
  const status = device.status || {};
  const decoded = device.decoded || {};
  const readOnly = Boolean(state.config && state.config.read_only);

  r.title.textContent = device.label;
  setPill(r.drivePill, status.drivestate, decoded.drive_severity);

  const blocked = readOnly || device.stale;
  r.startButton.disabled = blocked;
  r.stopButton.disabled = blocked;
  r.note.textContent = readOnly
    ? 'The broker runs in read-only mode; commands are disabled.'
    : device.stale
      ? 'No recent status from this device — commands are disabled until it reports again.'
      : '';

  if (state.chartView === 'chart') {
    chart.update(state.histories.get(device.device_id) || []);
  } else {
    fillHistoryTable(r.historyTable, state.histories.get(device.device_id) || []);
  }

  r.statuswordSub.textContent =
    `${decoded.statusword_hex || '—'} — decodes to ` +
    `"${decoded.statusword_state || 'Unknown'}"`;
  fillBitGrid(r.statuswordBits, decoded.statusword_bits, ['Fault', 'Warning']);

  r.controlwordSub.textContent = decoded.controlword_hex +
    (decoded.controlword_name ? ` — ${decoded.controlword_name}` : '');
  fillBitGrid(r.controlwordBits, decoded.controlword_bits, []);

  FIELD_ROWS.forEach(([label, value, annot], index) => {
    const cell = r.fieldCells[index];
    const rendered = String(value(device) ?? '—');
    // The parse-error row only makes sense for a device sending broken JSON.
    if (label === 'Status parse error') cell.row.hidden = !status.parse_error;
    cell.value.textContent = rendered;
    cell.annot.textContent = annot ? String(annot(device) ?? '') : '';
  });

  const commands = (device.commands || []).slice().reverse();
  r.commandHeading.hidden = commands.length === 0;
  r.commandTable.hidden = commands.length === 0;
  r.commandTable.replaceChildren();
  for (const entry of commands) {
    const row = document.createElement('tr');
    row.appendChild(text('th', null, `${formatClock(entry.t)}  ${entry.cmd}`));
    const cell = text('td', null, entry.accepted ? 'delivered' : 'refused');
    if (entry.detail) {
      cell.append(document.createTextNode(' '), text('span', 'annot', entry.detail));
    }
    row.appendChild(cell);
    r.commandTable.appendChild(row);
  }
}

function fillHistoryTable(container, history) {
  const table = document.createElement('table');
  table.className = 'fields';

  const header = document.createElement('tr');
  header.append(text('th', null, 'Time'), text('th', null, 'Velocity  /  statusword'));
  table.appendChild(header);

  for (const sample of history.slice(-60).reverse()) {
    const row = document.createElement('tr');
    row.appendChild(text('th', null, formatClock(sample.t)));
    const cell = text('td', null, `${sample.actualvelocity}`);
    cell.append(document.createTextNode(' '),
                text('span', 'annot',
                     `${hex16(sample.statusword)}${sample.armed ? ' armed' : ''}`));
    row.appendChild(cell);
    table.appendChild(row);
  }

  if (!history.length) {
    const row = document.createElement('tr');
    row.append(text('th', null, '—'), text('td', null, 'no samples yet'));
    table.appendChild(row);
  }

  container.replaceChildren(table);
}

function renderDetail() {
  const deviceId = state.selected;
  const device = deviceId ? state.devices.get(deviceId) : null;

  if (!device) {
    el.detail.hidden = true;
    el.detail.replaceChildren();
    detail = null;
    return;
  }

  el.detail.hidden = false;
  if (!detail || detail.deviceId !== deviceId || detail.view !== state.chartView) {
    buildDetail(device);
  }
  updateDetail(device);
}

/* -------------------------------------------------------------- commands */

function confirmStart(device) {
  el.confirmTitle.textContent = `Arm ${device.label}?`;
  el.confirmBody.replaceChildren();

  const paragraphs = [
    ['This runs the CiA 402 enable ladder up to ', 'Operation enabled',
     ', which enables the drive’s power stage.'],
    ['The sample always writes a target velocity of ', '0',
     ', so no motion is commanded — but an armed drive is live and may hold ' +
     'position or resist being turned by hand.'],
    ['Stop writes the DS402 Shutdown controlword. It is ', 'not',
     ' a safety-rated or ramped stop, and must not be relied on as an emergency stop.'],
  ];

  for (const [before, strong, after] of paragraphs) {
    const p = document.createElement('p');
    p.append(document.createTextNode(before), text('strong', null, strong),
             document.createTextNode(after));
    el.confirmBody.appendChild(p);
  }

  el.confirmOk.textContent = 'Arm the drive';

  const onClose = () => {
    el.confirm.removeEventListener('close', onClose);
    if (el.confirm.returnValue === 'confirm') sendCommand(device.device_id, 'start');
  };
  el.confirm.addEventListener('close', onClose);
  el.confirm.returnValue = '';
  el.confirm.showModal();
}

async function sendCommand(deviceId, cmd) {
  try {
    const response = await fetch(`/api/devices/${deviceId}/command`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ cmd }),
    });

    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      toast(`${cmd} refused: ${body.detail || response.statusText}`, 'err');
      return;
    }

    toast(`${cmd} sent to the device`, 'ok');
  } catch (error) {
    toast(`${cmd} failed: ${error}`, 'err');
  }
}

/* -------------------------------------------------------------- plumbing */

function selectDevice(deviceId) {
  state.selected = state.selected === deviceId ? null : deviceId;
  detail = null;
  if (state.selected) loadHistory(state.selected);
  renderGrid();
  renderDetail();
}

async function loadHistory(deviceId) {
  // The websocket only carries new samples; backfill what the broker kept, so
  // the chart is not empty right after the page loads.
  if (state.histories.has(deviceId)) return;
  state.histories.set(deviceId, []);

  try {
    const response = await fetch(`/api/devices/${deviceId}`);
    if (!response.ok) return;

    const fetched = (await response.json()).history || [];
    const live = state.histories.get(deviceId) || [];
    // Anything that arrived over the websocket while this was in flight wins.
    const cutoff = live.length ? live[0].t : Infinity;
    state.histories.set(deviceId, fetched.filter((s) => s.t < cutoff).concat(live));

    if (state.selected === deviceId) renderDetail();
  } catch (error) {
    /* the websocket fills the chart in as new samples arrive */
  }
}

function recordSample(device) {
  const history = state.histories.get(device.device_id);
  if (!history) return;   // only devices the user opened need a client history

  const status = device.status || {};
  history.push({
    t: device.last_seen,
    actualvelocity: status.actualvelocity ?? 0,
    targetvelocity: status.targetvelocity ?? 0,
    statusword: status.statusword ?? 0,
    armed: Boolean(status.armed),
  });

  const limit = (state.config && state.config.history_length) || 600;
  if (history.length > limit) history.splice(0, history.length - limit);
}

function applyConfig(config) {
  state.config = config;
  el.endpoint.textContent = config.endpoint || '—';
  el.emptyEndpoint.textContent = config.endpoint || 'the ROUTER socket';
  el.compatBadge.hidden = !config.compat_segmented;
  el.readonlyBadge.hidden = !config.read_only;
  el.readonlyNotice.hidden = !config.read_only;
  el.safety.hidden = Boolean(config.read_only);
}

function setLinkState(online, label) {
  el.linkState.classList.toggle('online', online);
  el.linkState.classList.toggle('offline', !online);
  el.linkText.textContent = label;
}

function handleEvent(event) {
  switch (event.type) {
    case 'snapshot':
      applyConfig(event.config);
      state.devices = new Map(event.devices.map((d) => [d.device_id, d]));
      renderGrid();
      renderDetail();
      break;

    case 'update':
      state.clockOffset = event.device.last_seen - Date.now() / 1000;
      state.devices.set(event.device.device_id, event.device);
      recordSample(event.device);
      renderGrid();
      if (state.selected === event.device.device_id) renderDetail();
      break;

    case 'tick':
      state.clockOffset = event.now - Date.now() / 1000;
      state.devices = new Map(event.devices.map((d) => [d.device_id, d]));
      renderGrid();
      // 'update' refreshes the panel while status flows; this keeps the age
      // and the disabled controls honest once a device goes quiet.
      if (state.selected && state.devices.has(state.selected)) renderDetail();
      break;

    case 'device_gone':
      state.devices.delete(event.device_id);
      state.histories.delete(event.device_id);
      if (state.selected === event.device_id) state.selected = null;
      renderGrid();
      renderDetail();
      break;

    case 'command':
      if (!event.accepted) toast(`${event.cmd} refused: ${event.detail}`, 'err');
      break;

    default:
      break;
  }
}

function connect(attempt = 0) {
  const scheme = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const socket = new WebSocket(`${scheme}//${window.location.host}/ws`);
  let next = attempt;

  socket.addEventListener('open', () => {
    setLinkState(true, 'live');
    next = 0;
  });

  socket.addEventListener('message', (message) => {
    try {
      handleEvent(JSON.parse(message.data));
    } catch (error) {
      console.error('bad event from the broker', error);
    }
  });

  socket.addEventListener('close', () => {
    setLinkState(false, 'reconnecting…');
    const delay = Math.min(1000 * Math.pow(2, next), 15000);
    setTimeout(() => connect(next + 1), delay);
  });

  socket.addEventListener('error', () => socket.close());
}

// Fetch the configuration up front, so the safety banner and the read-only
// state are right even before the first websocket frame arrives.
fetch('/api/config')
  .then((response) => response.json())
  .then(applyConfig)
  .catch(() => {});

connect();
