const state = {
  window: '1h',
  rule: 'all',
  chart: 'tps',
  data: null,
};

const fmtInt = (n) => (n == null ? '—' : Number(n).toLocaleString('en-US'));
const fmtPct = (v) => (v == null ? '—' : `${(v * 100).toFixed(1)}%`);
const fmtLat = (ms) => (ms == null ? '—' : `${(ms / 1000).toFixed(1)}s`);

function fmtAmount(v, entity) {
  if (v == null) return '-';
  const n = Number(v);
  if (entity && entity.endsWith('USDT')) {
    return `$${n.toLocaleString('en-US', { maximumFractionDigits: 0 })}`;
  }
  return `${n >= 100 ? n.toLocaleString('en-US', { maximumFractionDigits: 1 }) : n.toFixed(2)} BTC`;
}

function shortEntity(s) {
  if (!s || s.length <= 16) return s || '-';
  return `${s.slice(0, 8)}…${s.slice(-5)}`;
}

function fmtTime(ms) {
  if (!ms) return '-';
  const d = new Date(ms);
  return d.toISOString().slice(11, 19);
}

function renderKpis(kpis) {
  document.getElementById('kpi-tps').innerHTML = `${Number(kpis.tps || 0).toFixed(1)}<span class="kpi-unit">ev/s</span>`;
  document.getElementById('kpi-events').textContent = `${fmtInt(kpis.events)} events`;

  document.getElementById('kpi-alerts').textContent = fmtInt(kpis.alerts);
  document.getElementById('kpi-tpfp').textContent = `${fmtInt(kpis.tp)} TP · ${fmtInt(kpis.fp)} FP`;

  document.getElementById('kpi-precision').textContent = fmtPct(kpis.precision);
  document.getElementById('kpi-recall').textContent = `Recall ${fmtPct(kpis.recall)}`;

  document.getElementById('kpi-f1').textContent = fmtPct(kpis.f1);
  document.getElementById('kpi-latency').textContent = `p50 ${fmtLat(kpis.p50_latency_ms)}`;
}

function renderChart(series) {
  const svg = document.getElementById('main-chart');
  const legend = document.getElementById('chart-legend');
  const readout = document.getElementById('chart-readout');
  const title = document.getElementById('chart-title');

  const W = 760;
  const H = 284;
  const pad = { top: 20, right: 20, bottom: 34, left: 52 };
  const plotW = W - pad.left - pad.right;
  const plotH = H - pad.top - pad.bottom;

  if (!series || series.length === 0) {
    svg.innerHTML = `<text x="${W / 2}" y="${H / 2}" text-anchor="middle" fill="#64748b" font-size="13">No telemetry yet</text>`;
    legend.innerHTML = '';
    readout.textContent = '';
    return;
  }

  const xAt = (i) => pad.left + (series.length === 1 ? plotW / 2 : (i / (series.length - 1)) * plotW);
  const tickIndices = [0, Math.floor((series.length - 1) / 2), series.length - 1].filter(
    (v, idx, arr) => arr.indexOf(v) === idx,
  );
  const xTicks = tickIndices
    .map((i, idx) => {
      const anchor = idx === 0 ? 'start' : idx === tickIndices.length - 1 ? 'end' : 'middle';
      return `<text x="${xAt(i).toFixed(1)}" y="${H - 8}" text-anchor="${anchor}" fill="#64748b" font-size="12" font-family="IBM Plex Mono, monospace">${fmtTime(series[i].ts)}</text>`;
    })
    .join('');

  if (state.chart === 'tps') {
    title.textContent = 'Throughput';
    const vals = series.map((d) => Number(d.tps || 0));
    const maxVal = Math.max(20, Math.ceil((Math.max(...vals) * 1.15) / 20) * 20);
    const yAt = (v) => pad.top + plotH - (v / maxVal) * plotH;

    const gridLines = [0, 0.25, 0.5, 0.75, 1]
      .map((t) => {
        const y = pad.top + plotH * (1 - t);
        const label = Math.round(maxVal * t);
        return `
        <line x1="${pad.left}" y1="${y}" x2="${W - pad.right}" y2="${y}" stroke="rgba(15,23,42,0.07)" stroke-width="1" />
        <text x="${pad.left - 10}" y="${y + 4}" text-anchor="end" fill="#64748b" font-size="12" font-family="IBM Plex Mono, monospace">${label}</text>`;
      })
      .join('');

    const pts = series.map((d, i) => `${xAt(i).toFixed(1)},${yAt(d.tps || 0).toFixed(1)}`).join(' ');
    const area = `${pad.left},${pad.top + plotH} ${pts} ${xAt(series.length - 1).toFixed(1)},${pad.top + plotH}`;

    const dots = series
      .map(
        (d, i) =>
          `<circle cx="${xAt(i).toFixed(1)}" cy="${yAt(d.tps || 0).toFixed(1)}" r="3.5" fill="#0f766e" data-idx="${i}" class="chart-pt" />`,
      )
      .join('');

    svg.innerHTML = `
      ${gridLines}
      <polygon points="${area}" fill="rgba(15, 118, 110, 0.08)" />
      <polyline points="${pts}" fill="none" stroke="#0f766e" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" />
      ${dots}
      ${xTicks}`;

    legend.innerHTML = `<span class="legend-item"><span class="legend-swatch" style="background:#0f766e"></span>Events / sec</span>`;
    const last = series[series.length - 1];
    readout.textContent = `${fmtTime(last.ts)} · ${Number(last.tps || 0).toFixed(1)} ev/s`;

    svg.querySelectorAll('.chart-pt').forEach((pt) => {
      pt.addEventListener('mouseenter', () => {
        const d = series[Number(pt.dataset.idx)];
        readout.textContent = `${fmtTime(d.ts)} · ${Number(d.tps || 0).toFixed(1)} ev/s`;
      });
    });
    return;
  }

  title.textContent = 'Live accuracy';
  const accVals = series.flatMap((d) => [d.precision, d.recall]).filter((v) => v != null);
  const minRaw = accVals.length ? Math.min(...accVals) : 0.7;
  const minDomain = Math.max(0, Math.floor((minRaw - 0.06) * 10) / 10);
  const span = Math.max(0.1, 1 - minDomain);
  const yAt = (v) => pad.top + plotH - (Math.max(minDomain, Math.min(1, v || minDomain)) - minDomain) / span * plotH;

  const gridLines = [0, 0.25, 0.5, 0.75, 1]
    .map((t) => {
      const y = pad.top + plotH * (1 - t);
      const val = Math.round((minDomain + span * t) * 100);
      return `
      <line x1="${pad.left}" y1="${y}" x2="${W - pad.right}" y2="${y}" stroke="rgba(15,23,42,0.07)" stroke-width="1" />
      <text x="${pad.left - 10}" y="${y + 4}" text-anchor="end" fill="#64748b" font-size="12" font-family="IBM Plex Mono, monospace">${val}%</text>`;
    })
    .join('');

  const lineFor = (key, color, dash = '') => {
    const pts = series
      .map((d, i) => (d[key] == null ? null : `${xAt(i).toFixed(1)},${yAt(d[key]).toFixed(1)}`))
      .filter(Boolean)
      .join(' ');
    if (!pts) return '';
    return `<polyline points="${pts}" fill="none" stroke="${color}" stroke-width="2" ${dash ? `stroke-dasharray="${dash}"` : ''} stroke-linejoin="round" stroke-linecap="round" />`;
  };

  const dots = series
    .map((d, i) =>
      d.precision == null
        ? ''
        : `<circle cx="${xAt(i).toFixed(1)}" cy="${yAt(d.precision).toFixed(1)}" r="3.5" fill="#0f766e" data-idx="${i}" class="chart-pt" />`,
    )
    .join('');

  svg.innerHTML = `
    ${gridLines}
    ${lineFor('precision', '#0f766e')}
    ${lineFor('recall', '#475569', '5 4')}
    ${dots}
    ${xTicks}`;

  legend.innerHTML = `
    <span class="legend-item"><span class="legend-swatch" style="background:#0f766e"></span>Precision</span>
    <span class="legend-item"><span class="legend-swatch" style="background:#475569"></span>Recall</span>`;
  const last = series[series.length - 1];
  readout.textContent = `${fmtTime(last.ts)} · P ${fmtPct(last.precision)} · R ${fmtPct(last.recall)}`;

  svg.querySelectorAll('.chart-pt').forEach((pt) => {
    pt.addEventListener('mouseenter', () => {
      const d = series[Number(pt.dataset.idx)];
      readout.textContent = `${fmtTime(d.ts)} · P ${fmtPct(d.precision)} · R ${fmtPct(d.recall)}`;
    });
  });
}

function renderEntities(entities) {
  const list = document.getElementById('entity-list');
  const meta = document.getElementById('entities-count');
  meta.textContent = `${entities.length} flagged`;

  if (!entities.length) {
    list.innerHTML = '<li class="empty-state">No flagged addresses</li>';
    return;
  }

  const maxAlerts = Math.max(1, ...entities.map((e) => e.alerts));
  list.innerHTML = entities.slice(0, 6).map((e) => {
    const pct = Math.round((e.alerts / maxAlerts) * 100);
    const rules = (e.rules || []).join(', ');
    return `
      <li class="entity-item">
        <div class="entity-row">
          <span class="entity-addr" title="${e.entity}">${shortEntity(e.entity)}</span>
          <span class="entity-count">${e.alerts} · ${rules}</span>
        </div>
        <div class="bar-track"><div class="bar-fill" style="width:${pct}%"></div></div>
      </li>`;
  }).join('');
}

function renderAlerts(alerts) {
  const tbody = document.getElementById('alerts-body');
  if (!alerts.length) {
    tbody.innerHTML = '<tr><td colspan="6" class="empty-state">No alerts for filter</td></tr>';
    return;
  }

  tbody.innerHTML = alerts.slice(0, 12).map((a) => `
    <tr>
      <td class="mono-cell muted-cell">${fmtTime(a.detected_at)}</td>
      <td><span class="rule-name">${a.rule}</span></td>
      <td class="mono-cell" title="${a.entity}">${shortEntity(a.entity)}</td>
      <td class="num">${fmtAmount(a.amount_total, a.entity)}</td>
      <td class="num muted-cell">${fmtLat(a.latency_ms)}</td>
      <td class="num"><span class="${a.is_true_positive ? 'label-tp' : 'label-fp'}">${a.is_true_positive ? 'TP' : 'FP'}</span></td>
    </tr>`).join('');
}

function renderSide(rules, thresholds) {
  const ruleList = document.getElementById('rule-list');
  ruleList.innerHTML = (rules || []).map((r) => `
    <li class="kv-row">
      <span class="kv-key">${r.rule}</span>
      <span class="kv-val">${fmtPct(r.precision)} · ${fmtLat(r.p50_ms)}</span>
    </li>`).join('') || '<li class="empty-state">No rules</li>';

  const thList = document.getElementById('threshold-list');
  thList.innerHTML = (thresholds || []).slice(0, 6).map((t) => {
    const val = t.asset === 'BTC' ? `${Number(t.threshold).toFixed(2)} BTC` : `$${Math.round(t.threshold).toLocaleString('en-US')}`;
    return `
      <li class="kv-row">
        <span class="kv-key">${t.asset}</span>
        <span class="kv-val">${val}</span>
      </li>`;
  }).join('') || '<li class="empty-state">Defaults active</li>';
}

function render(data) {
  state.data = data;
  const dot = document.getElementById('status-dot');
  const txt = document.getElementById('status-text');
  const isLive = data.mode === 'live';
  dot.classList.toggle('live', isLive);
  txt.textContent = isLive ? 'Live' : 'Snapshot';

  renderKpis(data.kpis || {});
  renderChart(data.series || []);
  renderEntities(data.top_entities || []);
  renderAlerts(data.alerts || []);
  renderSide(data.rules || [], data.thresholds || []);
}

async function fetchOverview() {
  try {
    const resp = await fetch(`/api/overview?window=${encodeURIComponent(state.window)}&rule=${encodeURIComponent(state.rule)}`);
    if (!resp.ok) return;
    render(await resp.json());
  } catch (err) {
    console.error('overview fetch failed', err);
  }
}

document.querySelectorAll('#window-switch .seg-item').forEach((btn) => {
  btn.addEventListener('click', () => {
    state.window = btn.dataset.window;
    document.querySelectorAll('#window-switch .seg-item').forEach((b) => b.classList.toggle('active', b === btn));
    fetchOverview();
  });
});

document.querySelectorAll('#chart-switch .seg-item').forEach((btn) => {
  btn.addEventListener('click', () => {
    state.chart = btn.dataset.chart;
    document.querySelectorAll('#chart-switch .seg-item').forEach((b) => b.classList.toggle('active', b === btn));
    if (state.data) renderChart(state.data.series || []);
  });
});

document.querySelectorAll('#rule-filter .seg-item').forEach((btn) => {
  btn.addEventListener('click', () => {
    state.rule = btn.dataset.rule;
    document.querySelectorAll('#rule-filter .seg-item').forEach((b) => b.classList.toggle('active', b === btn));
    fetchOverview();
  });
});

document.getElementById('refresh-btn').addEventListener('click', fetchOverview);

fetchOverview();
setInterval(fetchOverview, 10000);
