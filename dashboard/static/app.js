const state = {
  apiBase: localStorage.getItem('apiBase') || 'http://localhost:8000',
  stations: [],
  selectedStation: '',
};

const el = (id) => document.getElementById(id);
const fmt = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: 1 });

function api(path) {
  return fetch(`${state.apiBase}${path}`).then((r) => {
    if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
    return r.json();
  });
}

function kpiCard(label, value, unit = '', hint = '') {
  return `<article class="kpi"><p>${label}</p><strong>${value}${unit}</strong><span>${hint}</span></article>`;
}

function renderKpis(data) {
  el('kpis').innerHTML = [
    kpiCard('总桩数', data.total_piles ?? 0, '', `最近60秒上报 ${data.reporting_piles ?? 0}`),
    kpiCard('充电中', data.charging_piles ?? 0, '', `空闲 ${data.idle_piles ?? 0}`),
    kpiCard('故障/陈旧', `${data.fault_piles ?? 0}/${data.stale_piles ?? 0}`, '', 'FAULT / 超60秒未更新'),
    kpiCard('总功率', fmt.format(data.total_power_kw ?? 0), ' kW', 'pile_latest 汇总'),
    kpiCard('最高温度', fmt.format(data.max_temperature_c ?? 0), ' °C', `平均 ${fmt.format(data.avg_temperature_c ?? 0)} °C`),
    kpiCard('近10分钟告警', data.alerts_10m ?? 0, '', `CRITICAL ${data.critical_10m ?? 0} / MAJOR ${data.major_10m ?? 0}`),
  ].join('');
}

function renderStationOptions(stations) {
  const select = el('stationFilter');
  const current = select.value;
  select.innerHTML = '<option value="">全部站点</option>' + stations.map((s) => `<option value="${s.station_id}">${s.station_name || s.station_id}</option>`).join('');
  select.value = current;
}

function renderStationTable(stations) {
  el('stationTable').innerHTML = stations.map((s) => {
    const win = s.window_start ? new Date(s.window_start).toLocaleTimeString() : '-';
    return `<tr>
      <td><span class="badge"><span class="dot ${s.fault_piles > 0 ? 'FAULT' : s.charging_piles > 0 ? 'CHARGING' : 'IDLE'}"></span>${s.station_name || s.station_id}</span></td>
      <td>${s.city || '-'}</td>
      <td>${s.pile_count ?? s.unique_piles ?? 0}</td>
      <td>${s.charging_piles ?? 0}</td>
      <td>${s.fault_piles ?? 0}</td>
      <td>${fmt.format(s.sum_power_kw ?? 0)}</td>
      <td>${fmt.format(s.max_temperature_c ?? 0)} °C</td>
      <td>${win}</td>
    </tr>`;
  }).join('') || `<tr><td colspan="8" class="muted">等待 Flink 输出窗口结果...</td></tr>`;
}

function drawChart(rows) {
  const canvas = el('powerChart');
  const ctx = canvas.getContext('2d');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = Math.floor(rect.width * dpr);
  canvas.height = Math.floor(220 * dpr);
  ctx.scale(dpr, dpr);
  const width = rect.width;
  const height = 220;
  ctx.clearRect(0, 0, width, height);

  const pad = { left: 48, right: 18, top: 20, bottom: 34 };
  const plotW = width - pad.left - pad.right;
  const plotH = height - pad.top - pad.bottom;
  const values = rows.map((r) => Number(r.sum_power_kw || 0));
  const max = Math.max(10, ...values) * 1.15;

  ctx.strokeStyle = 'rgba(231,240,255,.13)';
  ctx.lineWidth = 1;
  ctx.font = '12px sans-serif';
  ctx.fillStyle = 'rgba(147,164,189,.9)';
  for (let i = 0; i <= 4; i++) {
    const y = pad.top + plotH * i / 4;
    ctx.beginPath();
    ctx.moveTo(pad.left, y);
    ctx.lineTo(width - pad.right, y);
    ctx.stroke();
    ctx.fillText(fmt.format(max * (1 - i / 4)), 8, y + 4);
  }

  if (!rows.length) {
    ctx.fillText('等待 station_minute_metrics 数据...', pad.left + 12, pad.top + 28);
    return;
  }

  ctx.beginPath();
  rows.forEach((r, i) => {
    const x = pad.left + (rows.length === 1 ? plotW : plotW * i / (rows.length - 1));
    const y = pad.top + plotH - (Number(r.sum_power_kw || 0) / max) * plotH;
    if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
  });
  ctx.strokeStyle = 'rgba(85,196,255,.95)';
  ctx.lineWidth = 3;
  ctx.stroke();

  ctx.lineTo(pad.left + plotW, pad.top + plotH);
  ctx.lineTo(pad.left, pad.top + plotH);
  ctx.closePath();
  const grad = ctx.createLinearGradient(0, pad.top, 0, height - pad.bottom);
  grad.addColorStop(0, 'rgba(85,196,255,.25)');
  grad.addColorStop(1, 'rgba(85,196,255,0)');
  ctx.fillStyle = grad;
  ctx.fill();

  ctx.fillStyle = 'rgba(147,164,189,.9)';
  const first = rows[0]?.window_start ? new Date(rows[0].window_start).toLocaleTimeString() : '';
  const last = rows.at(-1)?.window_start ? new Date(rows.at(-1).window_start).toLocaleTimeString() : '';
  ctx.fillText(first, pad.left, height - 10);
  ctx.fillText(last, width - pad.right - 70, height - 10);
}

function renderAlerts(alerts) {
  el('alerts').innerHTML = alerts.map((a) => {
    const ts = a.alert_ts ? new Date(a.alert_ts).toLocaleTimeString() : '';
    return `<article class="alert ${a.severity}">
      <strong>${a.severity} · ${a.alert_type}</strong>
      <div>${a.message}</div>
      <small>${ts} · ${a.station_id || '-'} · ${a.pile_id}</small>
    </article>`;
  }).join('') || `<p class="muted">暂无告警。风平浪静，Flink 也很清闲。</p>`;
}

function renderPileWall(piles) {
  el('pileWall').innerHTML = piles.map((p) => {
    const stale = Number(p.seconds_since_seen || 0) > 60;
    const statusClass = stale ? 'STALE' : p.status;
    return `<div class="pile" title="${p.pile_id}">
      <div>
        <div class="pile-code">${p.pile_id.split('-').slice(-1)[0]}</div>
        <div class="pile-meta">${fmt.format(p.power_kw ?? 0)}kW · ${fmt.format(p.temperature_c ?? 0)}°C</div>
      </div>
      <span class="dot ${statusClass}"></span>
    </div>`;
  }).join('') || `<p class="muted">等待 pile_latest 数据...</p>`;
}

function renderMap(stations) {
  const container = el('stationMap');
  if (!stations.length) {
    container.innerHTML = '<p class="muted" style="padding:14px">等待站点数据...</p>';
    return;
  }
  const lats = stations.map((s) => Number(s.lat)).filter(Number.isFinite);
  const lons = stations.map((s) => Number(s.lon)).filter(Number.isFinite);
  const minLat = Math.min(...lats), maxLat = Math.max(...lats);
  const minLon = Math.min(...lons), maxLon = Math.max(...lons);
  container.innerHTML = stations.map((s) => {
    const x = 10 + 80 * ((Number(s.lon) - minLon) / Math.max(0.00001, maxLon - minLon));
    const y = 88 - 76 * ((Number(s.lat) - minLat) / Math.max(0.00001, maxLat - minLat));
    const color = s.fault_piles > 0 ? 'var(--bad)' : s.charging_piles > 0 ? 'var(--good)' : 'var(--info)';
    return `<div class="map-point" style="left:${x}%; top:${y}%; background:${color}; box-shadow: 0 0 24px ${color}"></div>
      <div class="map-label" style="left:${x}%; top:${y}%">${s.city} · ${fmt.format(s.total_power_kw ?? s.sum_power_kw ?? 0)}kW</div>`;
  }).join('');
}

async function refresh() {
  state.apiBase = el('apiBase').value.trim().replace(/\/$/, '');
  localStorage.setItem('apiBase', state.apiBase);
  const stationParam = state.selectedStation ? `&station_id=${encodeURIComponent(state.selectedStation)}` : '';
  const [kpis, stations, piles, alerts, trend, layout] = await Promise.all([
    api('/api/kpis'),
    api('/api/stations'),
    api('/api/piles?limit=200'),
    api('/api/alerts?limit=30'),
    api(`/api/power-trend?minutes=30${stationParam}`),
    api('/api/station-layout'),
  ]);
  state.stations = stations;
  renderKpis(kpis);
  renderStationOptions(stations);
  renderStationTable(stations);
  renderAlerts(alerts);
  renderPileWall(piles);
  renderMap(layout);
  drawChart(trend);
  el('lastUpdated').textContent = `已刷新 ${new Date().toLocaleTimeString()}`;
}

el('apiBase').value = state.apiBase;
el('refreshBtn').addEventListener('click', () => refresh().catch(showError));
el('stationFilter').addEventListener('change', (e) => {
  state.selectedStation = e.target.value;
  refresh().catch(showError);
});
window.addEventListener('resize', () => refresh().catch(() => {}));

function showError(err) {
  console.error(err);
  el('lastUpdated').textContent = `刷新失败：${err.message}`;
}

refresh().catch(showError);
setInterval(() => refresh().catch(showError), 5000);
