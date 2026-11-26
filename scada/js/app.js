(function () {
'use strict';
var API = 'http://localhost:8000', WSU = 'ws://localhost:8000/ws/telemetry', STALE = 15, WIN = 300000;
var $ = function (i) { return document.getElementById(i); };
var S = { dev: null, latest: {}, ages: {}, seenAge: null, health: null, apiOk: false, wsOpen: false, hist: {}, log: [], dirty: true, lastPoll: 0, sig: '' };
var SENS = [['air_temperature_c', 'AIR TEMP', '°C', 1], ['relative_humidity_pct', 'HUMIDITY', '%', 1], ['relative_light_pct', 'LIGHT', '%', 0], ['ph', 'pH', 'pH', 2], ['tds_ppm', 'TDS', 'ppm', 0], ['water_temperature_c', 'WATER TEMP', '°C', 1]];
var TR = [['ph', 'pH', 'pH', 2, 5.5, 6.8], ['ec_ms_cm', 'EC', 'mS/cm', 2, 0.8, 2.0], ['water_temperature_c', 'WATER TEMP', '°C', 1, 18, 28], ['dissolved_oxygen_mg_l', 'DISSOLVED O₂', 'mg/L', 1, 5, null]];
var RS = [['volume_l', 'VOLUME', 'L', 2], ['ec_ms_cm', 'EC', 'mS/cm', 2], ['tds_ppm_derived', 'TDS (DERIVED)', 'ppm', 0], ['nutrient_availability_pct', 'NUTRIENTS', '%', 0], ['dissolved_oxygen_mg_l', 'DISSOLVED O₂', 'mg/L', 1]];
var PUMPS = [['nutrient_a', 'NUTR A'], ['nutrient_b', 'NUTR B'], ['ph_up', 'pH UP'], ['ph_down', 'pH DOWN']];
var KEY = { sensors: 'sensors', plants: 'plants', reservoir: 'reservoir', actuators: 'actuators', device: 'status' };
var LIM = { ph: [5.5, 6.8], ec_ms_cm: [0.8, 2.0], water_temperature_c: [18, 28], dissolved_oxygen_mg_l: [5, null] };
var CAP_L = 5, TANK_FLOOR = 540, L_PX = 50; /* schematic scale: 50 px per litre, 0 L at y=540 */
var C = { grid: '#d5d9dd', lim: '#c62828', trace: '#0b4a85', txt: '#4b5660' };

function el(t, c, x) { var e = document.createElement(t); if (c) e.className = c; if (x != null) e.textContent = x; return e; }
function svg(t, a) { var e = document.createElementNS('http://www.w3.org/2000/svg', t); for (var k in a) e.setAttribute(k, a[k]); return e; }
function num(v) { return typeof v === 'number' && isFinite(v); }
function f(v, d) { return num(v) ? v.toFixed(d) : '—'; }
function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
function tm(iso) { var d = new Date(iso); return isNaN(d) ? '—' : d.toLocaleTimeString(); }
function ageOf(o) { return o ? o.v + (performance.now() - o.at) / 1000 : null; }
function isStale(type) { var a = ageOf(S.ages[type]); return a != null && a > STALE; }
function alm(key, v) {
  var l = LIM[key]; if (!l || !num(v)) return '';
  return ((l[0] != null && v < l[0]) || (l[1] != null && v > l[1])) ? 'wa' : '';
}
function norm(type, o) {
  o = o || {}; if (o.data && typeof o.data === 'object') o = o.data;
  if (Array.isArray(o)) return o;
  var i = o[KEY[type]]; return i !== undefined ? i : o;
}

/* ---------- data ---------- */
function addPoint(type, p, t) {
  var list = type === 'sensors' ? SENS : type === 'reservoir' ? TR : null;
  if (!list || !p) return;
  list.forEach(function (d) {
    var v = p[d[0]]; if (!num(v)) return;
    var k = type[0] + '_' + d[0], a = S.hist[k] || (S.hist[k] = []);
    a.push({ t: t, v: v }); if (a.length > 600) a.shift();
  });
}
function applySnap(d) {
  if (!d) return;
  var L = d.latest || {};
  Object.keys(KEY).forEach(function (k) { if (L[k] != null) S.latest[k] = norm(k, L[k]); });
  var A = d.latest_ages_seconds || {};
  Object.keys(A).forEach(function (k) { if (num(A[k])) S.ages[k] = { v: A[k], at: performance.now() }; });
  if (num(d.last_seen_age_seconds)) S.seenAge = { v: d.last_seen_age_seconds, at: performance.now() };
  S.dirty = true;
}
function onEv(d) {
  var ev = d.data || {}, type = d.event_type || ev.event_type;
  if (!ev.event_type) ev.event_type = type;
  if (!ev.timestamp) ev.timestamp = d.timestamp;
  if (KEY[type]) {
    S.latest[type] = norm(type, ev);
    S.ages[type] = { v: 0, at: performance.now() };
    addPoint(type, S.latest[type], Date.parse(ev.timestamp) || Date.now());
  }
  S.seenAge = { v: 0, at: performance.now() };
  S.log.unshift(ev); if (S.log.length > 100) S.log.length = 100;
  S.dirty = true;
}
function jget(p) { return fetch(API + p, { cache: 'no-store' }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
function loadHealth() { return jget('/health').then(function (h) { S.health = h; S.apiOk = true; }).catch(function () { S.apiOk = false; }); }
function loadSnap() {
  if (!S.dev) return Promise.resolve();
  return jget('/api/v1/devices/' + encodeURIComponent(S.dev)).then(function (d) { S.apiOk = true; applySnap(d); }).catch(function () { S.apiOk = false; });
}
function seed() {
  var id = S.dev; if (!id) return;
  Promise.all(['sensors', 'reservoir'].map(function (t) {
    return jget('/api/v1/devices/' + encodeURIComponent(id) + '/history/' + t + '?limit=120').then(function (r) {
      return (r.events || []).map(function (e) { return [t, e]; });
    }).catch(function () { return []; });
  })).then(function (res) {
    if (id !== S.dev) return;
    S.hist = {};
    res.forEach(function (arr) {
      arr.sort(function (a, b) { return Date.parse(a[1].timestamp) - Date.parse(b[1].timestamp); });
      arr.forEach(function (x) { addPoint(x[0], norm(x[0], x[1]), Date.parse(x[1].timestamp) || Date.now()); });
    });
  });
  jget('/api/v1/events/recent?limit=100').then(function (r) {
    S.log = (r.events || []).filter(function (e) { return !e.device_id || e.device_id === id; })
      .sort(function (a, b) { return Date.parse(b.timestamp) - Date.parse(a.timestamp); }).slice(0, 100);
    S.dirty = true;
  }).catch(function () {});
}
function initDev() { S.hist = {}; S.latest = {}; S.ages = {}; S.seenAge = null; S.log = []; S.dirty = true; plSig = null; loadSnap(); seed(); }
function loadDevices() {
  jget('/api/v1/devices').then(function (r) {
    var sel = $('dev'), list = r.devices || [];
    sel.textContent = '';
    list.forEach(function (d) { var o = el('option', '', d.device_id); o.value = d.device_id; sel.appendChild(o); });
    if (list.length && !S.dev) { S.dev = list[0].device_id; initDev(); }
    if (S.dev) sel.value = S.dev;
  }).catch(function () {});
}

/* ---------- websocket ---------- */
var ws, bi = 0, BO = [1, 2, 4, 8, 15], rt;
function retry() { clearTimeout(rt); rt = setTimeout(conn, BO[Math.min(bi, BO.length - 1)] * 1000); bi++; }
function conn() {
  try { ws = new WebSocket(WSU); } catch (e) { retry(); return; }
  ws.onopen = function () { S.wsOpen = true; bi = 0; S.lastPoll = Date.now(); loadHealth(); loadSnap(); };
  ws.onmessage = function (m) {
    var d; try { d = JSON.parse(m.data); } catch (e) { return; }
    if (d.type === 'snapshot') { if (d.devices && d.devices[S.dev]) applySnap(d.devices[S.dev]); }
    else if (d.type === 'event' && d.device_id === S.dev) onEv(d);
  };
  ws.onclose = function () { S.wsOpen = false; retry(); };
  ws.onerror = function () { try { ws.close(); } catch (e) {} };
}

/* ---------- alarms ---------- */
function alarms() {
  var a = [], r = S.latest.reservoir || {}, s = S.latest.sensors || {}, d = S.latest.device || {};
  function rng(n, v, lo, hi, u) { if (num(v) && (v < lo || v > hi)) a.push(['WARNING', n + ' OUT OF RANGE ' + f(v, 2) + ' ' + u + ' (' + lo + '–' + hi + ')']); }
  if (r.low_water === true || s.low_water === true || d.low_water === true || (num(r.volume_l) && num(r.low_water_threshold_l) && r.volume_l <= r.low_water_threshold_l)) a.push(['CRITICAL', 'LOW WATER ' + f(r.volume_l, 2) + ' L']);
  rng('pH', r.ph, 5.5, 6.8, 'pH'); rng('EC', r.ec_ms_cm, 0.8, 2.0, 'mS/cm'); rng('WATER TEMP', r.water_temperature_c, 18, 28, '°C');
  if (num(r.dissolved_oxygen_mg_l) && r.dissolved_oxygen_mg_l < 5) a.push(['WARNING', 'LOW DISSOLVED O₂ ' + f(r.dissolved_oxygen_mg_l, 1) + ' mg/L (<5)']);
  var sa = ageOf(S.seenAge);
  if (sa != null && sa > STALE) a.push(['CRITICAL', 'DATA STALE ' + Math.floor(sa) + ' s (>' + STALE + ')']);
  if (!S.apiOk && !S.wsOpen) a.push(['CRITICAL', 'API UNREACHABLE']);
  return a;
}

/* ---------- canvas ---------- */
function fit(c) {
  var r = window.devicePixelRatio || 1, w = c.clientWidth, h = c.clientHeight;
  if (c.width !== Math.round(w * r) || c.height !== Math.round(h * r)) { c.width = Math.round(w * r); c.height = Math.round(h * r); }
  var x = c.getContext('2d'); x.setTransform(r, 0, 0, r, 0, 0); x.clearRect(0, 0, w, h); return [x, w, h];
}
function line(c, pts, lo, hi, big, d) {
  var F = fit(c), x = F[0], w = F[1], h = F[2]; if (w < 2) return;
  var t0 = Date.now() - WIN, p = (pts || []).filter(function (q) { return q.t >= t0; }), mn = Infinity, mx = -Infinity;
  p.forEach(function (q) { mn = Math.min(mn, q.v); mx = Math.max(mx, q.v); });
  if (big) [lo, hi].forEach(function (v) { if (num(v)) { mn = Math.min(mn, v); mx = Math.max(mx, v); } });
  x.font = '10px Consolas, monospace'; x.fillStyle = C.txt;
  if (!isFinite(mn)) { x.fillText('NO DATA', 6, h / 2); return; }
  if (mx - mn < 1e-6) { mn -= .5; mx += .5; }
  var pd = (mx - mn) * .12; mn -= pd; mx += pd;
  var L = big ? 38 : 0, X = function (t) { return L + (t - t0) / WIN * (w - L - 2); }, Y = function (v) { return h - 3 - (v - mn) / (mx - mn) * (h - 6); };
  if (big) {
    x.strokeStyle = C.grid; x.lineWidth = 1;
    for (var k = 1; k < 5; k++) { var gx = Math.round(X(t0 + k * 60000)) + .5; x.beginPath(); x.moveTo(gx, 0); x.lineTo(gx, h); x.stroke(); }
    for (var i = 0; i < 3; i++) { var gv = mn + (mx - mn) * i / 2, gy = Y(gv); x.beginPath(); x.moveTo(L, gy); x.lineTo(w, gy); x.stroke(); x.fillText(gv.toFixed(d), 3, Math.max(gy - 2, 10)); }
    x.strokeStyle = C.lim; x.setLineDash([5, 3]);
    [lo, hi].forEach(function (v) { if (num(v)) { x.beginPath(); x.moveTo(L, Y(v)); x.lineTo(w, Y(v)); x.stroke(); } });
    x.setLineDash([]);
  }
  x.strokeStyle = C.trace; x.lineWidth = 1.5; x.beginPath();
  p.forEach(function (q, i) { var px = X(q.t), py = Y(q.v); if (i) x.lineTo(px, py); else x.moveTo(px, py); });
  x.stroke();
  if (p.length) { var e = p[p.length - 1]; x.fillStyle = C.trace; x.fillRect(X(e.t) - 2, Y(e.v) - 2, 4, 4); }
}

/* ---------- UI build ---------- */
/* local, visual-only overrides: null = follow live data */
var OV = { grow_light: null, aeration: null, pumps: {} };
function liveOn(v) { return v == null ? null : v === true || v === 'on'; }
function shownLight() { var a = S.latest.actuators || {}; return OV.grow_light != null ? OV.grow_light : liveOn(a.grow_light); }
function shownAir() { var a = S.latest.actuators || {}; return OV.aeration != null ? OV.aeration : liveOn(a.aeration); }
function shownPump(k) { var q = ((S.latest.actuators || {}).pumps || {})[k] || {}; return OV.pumps[k] != null ? OV.pumps[k] : (q.active == null ? null : q.active === true); }
function toggle(k) {
  if (k === 'grow_light') OV.grow_light = shownLight() !== true;
  else if (k === 'aeration') OV.aeration = shownAir() !== true;
  else OV.pumps[k] = shownPump(k) !== true;
  render();
}
function clearOv() { OV.grow_light = null; OV.aeration = null; OV.pumps = {}; render(); }
function hit(node, k, label) {
  node.classList.add('hit'); node.setAttribute('role', 'button'); node.setAttribute('tabindex', '0'); node.setAttribute('aria-label', 'Toggle ' + label);
  node.addEventListener('click', function () { toggle(k); });
  node.addEventListener('keydown', function (e) { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); toggle(k); } });
}
var tiles = [], trends = [], rsv = [], act = { pumps: {} }, skid = {}, plSig = null;
SENS.forEach(function (d) {
  var t = el('div', 'tile'), v = el('div', 'val'), n = el('span', '', '—'), w = el('div', 'sp'), c = el('canvas');
  v.appendChild(n); v.appendChild(el('span', 'unit', d[2])); w.appendChild(c);
  t.appendChild(el('div', 'lbl', d[1])); t.appendChild(v); t.appendChild(w);
  $('tiles').appendChild(t); tiles.push({ d: d, t: t, n: n, c: c });
});
TR.forEach(function (d) {
  var w = el('div', 'tr'), hd = el('div', 'trh'), v = el('span', 'trv', '—'), cv = el('div', 'cv'), c = el('canvas');
  hd.appendChild(el('span', 'lbl', d[1] + ' (' + d[2] + ')')); hd.appendChild(v); cv.appendChild(c);
  w.appendChild(hd); w.appendChild(cv); $('trends').appendChild(w); trends.push({ d: d, v: v, c: c });
});
RS.forEach(function (d) {
  var r = el('div', 'kv'), b = el('b', '', '—'), u = el('span', 'rv');
  u.appendChild(b); u.appendChild(el('span', 'unit', d[2]));
  r.appendChild(el('span', 'lbl', d[1])); r.appendChild(u); $('rsv').appendChild(r); rsv.push({ d: d, b: b });
});
function mkBadge() { return el('span', 'bdg', '—'); }
function actRow(name) {
  var tr = el('tr'), td = el('td'), b = mkBadge(), rem = el('td', '', ''), fl = el('td', '', '');
  td.appendChild(b); tr.appendChild(el('td', '', name)); tr.appendChild(td); tr.appendChild(rem); tr.appendChild(fl);
  $('act').appendChild(tr); return { b: b, rem: rem, fl: fl };
}
[['grow_light', 'GROW LIGHT'], ['aeration', 'AERATION']].forEach(function (k) { act[k[0]] = actRow(k[1]).b; hit(act[k[0]], k[0], k[1]); });
PUMPS.forEach(function (p) { act.pumps[p[0]] = actRow(p[1]); hit(act.pumps[p[0]].b, p[0], p[1]); });

/* pump skid under the tank: four dosing pumps + air pump */
PUMPS.concat([['air', 'AIR PUMP']]).forEach(function (p, i) {
  var x = 10 + i * 100, cx = x + 46, g = svg('g', {});
  var rc = svg('rect', { x: x, y: 566, width: 92, height: 56, 'class': 'pbox' });
  var lp = svg('circle', { cx: x + 82, cy: 577, r: 4, 'class': 'plamp' });
  var n = svg('text', { x: x + 6, y: 580, 'class': 'pn' }), s = svg('text', { x: x + 6, y: 597, 'class': 'ps' }), q = svg('text', { x: x + 6, y: 613, 'class': 'pq' });
  n.textContent = p[1]; s.textContent = '—'; q.textContent = '';
  var stub = null;
  if (i < 4) { stub = svg('line', { x1: cx, y1: 566, x2: cx, y2: 556, 'class': 'pipe' }); g.appendChild(stub); }
  g.appendChild(rc); g.appendChild(lp); g.appendChild(n); g.appendChild(s); g.appendChild(q);
  hit(g, p[0] === 'air' ? 'aeration' : p[0], p[1]);
  $('skid').appendChild(g); skid[p[0]] = { rc: rc, lp: lp, s: s, q: q, stub: stub };
});
function setB(b, on) { b.textContent = on === true ? 'ON' : on === false ? 'OFF' : '—'; b.className = 'bdg' + (on === true ? ' on' : ''); }

/* ---------- plants: net pots, stems, leaves, roots ---------- */
function plantList() { var p = S.latest.plants; return (p && Array.isArray(p) ? p : (p && p.plants)) || []; }
function leafPath(l) { var w = l * 0.42; return 'M0,0 Q' + (l * 0.5) + ',' + (-w) + ' ' + l + ',0 Q' + (l * 0.5) + ',' + w + ' 0,0Z'; }
function healthCol(h) { return !num(h) ? '#8a948a' : h >= 70 ? '#4d8a34' : h >= 40 ? '#a9a32e' : '#8b5a2b'; }
function drawPlants(pl) {
  var sig = JSON.stringify(pl.map(function (p) { return [p.plant_id, p.height_cm, p.leaf_count, p.health_pct, p.age_days]; }));
  if (sig === plSig) return; plSig = sig;
  var G = $('plants-g'), R = $('roots-g'); G.textContent = ''; R.textContent = '';
  var n = clamp(pl.length || 4, 1, 12), sp = 216 / n, pw = clamp(sp - 10, 14, 34);
  for (var i = 0; i < n; i++) {
    var p = pl[i], cx = 170 + sp * (i + 0.5), g = svg('g', {});
    if (p) {
      var ht = num(p.height_cm) ? p.height_cm : 2, sh = clamp(10 + ht * 3.2, 14, 150), col = healthCol(p.health_pct);
      var nl = num(p.leaf_count) ? clamp(Math.round(p.leaf_count), 0, 14) : 4, ll = Math.min(clamp(8 + ht * 0.7, 9, 26), sp * 0.75);
      var tt = svg('title', {}); tt.textContent = (p.plant_id != null ? p.plant_id : '#' + (i + 1)) + ' | height ' + f(p.height_cm, 1) + ' cm | leaves ' + f(p.leaf_count, 0) + ' | health ' + f(p.health_pct, 0) + ' %';
      g.appendChild(tt);
      g.appendChild(svg('line', { 'class': 'stem', x1: cx, y1: 246, x2: cx, y2: 246 - sh }));
      for (var j = 0; j < nl; j++) {
        var top = j === nl - 1, a = top ? -90 : (j % 2 ? -(180 - 40 - (j % 3) * 10) : -40 - (j % 3) * 10), t = nl > 1 ? 0.3 + 0.7 * (j + 1) / nl : 1;
        g.appendChild(svg('path', { d: leafPath(top ? ll * 0.8 : ll), fill: col, stroke: '#2f5a20', 'stroke-width': .6, transform: 'translate(' + cx + ',' + (246 - sh * Math.min(t, 1)) + ') rotate(' + a + ')' }));
      }
      var rl = clamp(10 + ht * 3, 10, 150);
      [-1, 0, 1].forEach(function (k) {
        var len = rl * (1 - 0.18 * Math.abs(k)), x0 = cx + k * pw * 0.22;
        R.appendChild(svg('path', { 'class': 'root', d: 'M' + x0 + ',280 Q' + (x0 + k * 7) + ',' + (280 + len * 0.55) + ' ' + (x0 - k * 2) + ',' + (280 + len) }));
      });
    }
    g.appendChild(svg('rect', { 'class': 'rim', x: cx - pw / 2 - 3, y: 246, width: pw + 6, height: 4 }));
    g.appendChild(svg('polygon', { 'class': 'pot', points: (cx - pw / 2) + ',250 ' + (cx + pw / 2) + ',250 ' + (cx + pw / 2 - 4) + ',280 ' + (cx - pw / 2 + 4) + ',280' }));
    var nt = svg('text', { 'class': 'potn', x: cx, y: 270, 'text-anchor': 'middle' }); nt.textContent = i + 1; g.appendChild(nt);
    G.appendChild(g);
  }
}

/* ---------- render ---------- */
function render() {
  var now = new Date(), r = S.latest.reservoir || {}, s = S.latest.sensors || {}, a = S.latest.actuators || {}, d = S.latest.device || {};
  $('clock').textContent = now.toLocaleDateString() + ' ' + now.toLocaleTimeString();
  var sa = ageOf(S.seenAge), stale = sa != null && sa > STALE, b = $('badge'), bt, bc;
  if (!S.wsOpen) { if (!S.apiOk) { bt = 'OFFLINE'; bc = 'er'; } else { bt = 'RECONNECTING'; bc = 'wa'; } }
  else if (stale) { bt = 'STALE'; bc = 'wa'; } else { bt = 'LIVE'; bc = 'ok'; }
  b.textContent = bt; b.className = 'bdg ' + bc;
  $('upd').textContent = 'LAST UPDATE ' + (sa == null ? '—' : Math.floor(sa) + 's ago');
  $('sim').textContent = 'SIM ' + f(d.simulated_time_hours, 2) + ' h  ×' + (d.simulation_speed != null ? d.simulation_speed : '—');

  var al = alarms(), crit = al.filter(function (x) { return x[0] === 'CRITICAL'; }).length, lowWater = al.some(function (x) { return x[1].indexOf('LOW WATER') === 0; });
  var ab = $('abadge'); ab.textContent = al.length; ab.className = 'bdg ' + (crit ? 'er' : al.length ? 'wa' : 'ok');

  /* reservoir: water level and scale marker */
  var vol = r.volume_l, fr = num(vol) ? clamp(vol / CAP_L, 0, 1) : 0, sy = TANK_FLOOR - CAP_L * L_PX * fr;
  $('wg').style.transform = 'translateY(' + sy + 'px)'; $('lvl').style.transform = 'translateY(' + sy + 'px)';
  $('wlabel').textContent = f(vol, 2) + ' L';
  $('lvlbox').setAttribute('class', 'rb' + (lowWater ? ' er' : '')); $('wlabel').setAttribute('class', 'rbv' + (lowWater ? ' er' : ''));
  var lt = r.low_water_threshold_l, ll = $('lowln');
  if (num(lt)) { ll.setAttribute('display', 'inline'); ll.setAttribute('transform', 'translate(0,' + (TANK_FLOOR - clamp(lt, 0, CAP_L) * L_PX) + ')'); } else ll.setAttribute('display', 'none');

  /* aeration and grow light */
  var gl = shownLight(), ae = shownAir(), aer = ae === true, lon = gl === true;
  $('bubbles').setAttribute('class', aer ? 'on' : ''); $('bubbles').style.setProperty('--rise', Math.max(0, 520 - sy) + 'px');
  $('airln').setAttribute('class', 'pipe air' + (aer ? ' on' : ''));
  $('rays').setAttribute('class', lon ? 'on' : ''); $('beam').setAttribute('class', lon ? 'on' : '');
  $('lamp').setAttribute('class', 'lamp' + (lon ? ' on' : ''));
  $('lightst').textContent = gl == null ? '—' : lon ? 'ON' : 'OFF';
  var ak = skid.air; ak.rc.setAttribute('class', 'pbox' + (aer ? ' on' : '')); ak.lp.setAttribute('class', 'plamp' + (aer ? ' on' : '')); ak.s.textContent = ae == null ? '—' : aer ? 'ON' : 'OFF';

  /* dosing pumps */
  var pm = a.pumps || {}, anyDose = false;
  PUMPS.forEach(function (p) {
    var q = pm[p[0]] || {}, pa = shownPump(p[0]), on = pa === true, o = skid[p[0]], u = act.pumps[p[0]]; anyDose = anyDose || on;
    o.rc.setAttribute('class', 'pbox' + (on ? ' on' : '')); o.lp.setAttribute('class', 'plamp' + (on ? ' on' : ''));
    o.stub.setAttribute('class', 'pipe' + (on ? ' on' : ''));
    o.s.textContent = pa == null ? '—' : on ? 'ON' : 'OFF';
    o.q.textContent = on && num(q.flow_ml_min) ? f(q.flow_ml_min, 1) + ' mL/m ' + f(q.remaining_seconds, 0) + 's' : '';
    setB(u.b, pa == null ? null : on); u.rem.textContent = f(q.remaining_seconds, 0); u.fl.textContent = f(q.flow_ml_min, 1);
  });
  $('dose').setAttribute('class', 'pipe' + (anyDose ? ' on' : ''));
  setB(act.grow_light, gl == null ? null : lon); setB(act.aeration, ae == null ? null : aer);
  var anyOv = OV.grow_light != null || OV.aeration != null || Object.keys(OV.pumps).some(function (k) { return OV.pumps[k] != null; });
  $('ovr').style.display = anyOv ? '' : 'none';

  $('p-tank').classList.toggle('stale', isStale('reservoir')); $('p-res').classList.toggle('stale', isStale('reservoir'));
  $('p-act').classList.toggle('stale', isStale('actuators')); $('p-plants').classList.toggle('stale', isStale('plants'));
  $('p-sens').classList.toggle('stale', isStale('sensors')); $('p-trend').classList.toggle('stale', isStale('reservoir'));

  tiles.forEach(function (t) { var v = s[t.d[0]]; t.n.textContent = f(v, t.d[3]); t.t.className = 'tile ' + alm(t.d[0], v); line(t.c, S.hist['s_' + t.d[0]], null, null, false, 0); });
  trends.forEach(function (t) { var v = r[t.d[0]]; t.v.textContent = f(v, t.d[3]); t.v.className = 'trv ' + alm(t.d[0], v); line(t.c, S.hist['r_' + t.d[0]], t.d[4], t.d[5], true, t.d[3]); });
  rsv.forEach(function (x) {
    var v = r[x.d[0]], c = alm(x.d[0], v);
    if (x.d[0] === 'volume_l' && num(v) && num(lt) && v <= lt) c = 'er';
    x.b.textContent = f(v, x.d[3]); x.b.className = c;
  });
  drawPlants(plantList());

  var sig = al.join('|');
  if (sig !== S.sig) {
    S.sig = sig; var ul = $('alarms'); ul.textContent = '';
    if (!al.length) ul.appendChild(el('li', 'OK', 'OK — NO ACTIVE ALARMS'));
    al.forEach(function (x) { ul.appendChild(el('li', x[0], x[0] + ': ' + x[1])); });
    $('acount').textContent = '(' + al.length + ')';
  }
  if (S.dirty) { S.dirty = false; tables(); }
}
function tables() {
  var tb = $('plants'), pl = plantList();
  tb.textContent = '';
  pl.forEach(function (p) {
    var tr = el('tr'); [p.plant_id, f(p.age_days, 0), f(p.height_cm, 1), f(p.leaf_count, 0), f(p.biomass_g, 1)].forEach(function (v) { tr.appendChild(el('td', '', v == null ? '—' : v)); });
    var td = el('td'), bar = el('div', 'bar'), i = el('i'), h = p.health_pct;
    i.style.width = (num(h) ? Math.max(0, Math.min(100, h)) : 0) + '%'; if (num(h) && h < 40) i.className = 'er'; else if (num(h) && h < 70) i.className = 'wa';
    bar.appendChild(i); td.appendChild(bar); td.appendChild(el('span', 'm', f(h, 0) + '%')); tr.appendChild(td); tb.appendChild(tr);
  });
  if (!pl.length) { var e = el('tr'); e.appendChild(el('td', '', '—')); tb.appendChild(e); }
  var lb = $('log'); lb.textContent = '';
  S.log.forEach(function (e) {
    var tr = el('tr'), sm = summ(e); [tm(e.timestamp), (e.event_type || '—').toUpperCase(), e.sequence != null ? e.sequence : '—', sm].forEach(function (v) { tr.appendChild(el('td', '', v)); });
    tr.lastChild.title = sm; lb.appendChild(tr);
  });
}
function summ(e) {
  var t = e.event_type;
  if (t === 'sensors') { var s = e.sensors || {}; return 'pH ' + f(s.ph, 2) + ' TDS ' + f(s.tds_ppm, 0) + ' AIR ' + f(s.air_temperature_c, 1); }
  if (t === 'plants') return (e.plant_count != null ? e.plant_count : '—') + ' plants';
  if (t === 'reservoir') { var r = e.reservoir || {}; return 'VOL ' + f(r.volume_l, 2) + ' L pH ' + f(r.ph, 2) + ' EC ' + f(r.ec_ms_cm, 2); }
  if (t === 'actuators') { var a = e.actuators || {}; return 'LIGHT ' + String(a.grow_light || '—').toUpperCase() + ' AIR ' + String(a.aeration || '—').toUpperCase(); }
  if (t === 'device') { var d = e.status || {}; return 'UPTIME ' + f(d.uptime_seconds, 0) + ' s MQTT ' + (d.mqtt_connected == null ? '—' : d.mqtt_connected ? 'UP' : 'DOWN'); }
  if (t === 'command_ack') return (e.actuator || '—') + ' ' + (e.accepted ? 'ACCEPTED' : 'REJECTED') + ' ' + (e.reason || '');
  return '—';
}

/* ---------- start ---------- */
var last = 0;
function loop(ts) { if (ts - last >= 100) { last = ts; try { render(); } catch (e) { /* keep running */ } } requestAnimationFrame(loop); }
hit($('fix'), 'grow_light', 'grow light'); hit($('lamp'), 'grow_light', 'grow light');
$('ovr').addEventListener('click', clearOv);
$('dev').addEventListener('change', function () { S.dev = this.value; initDev(); });
setInterval(function () {
  var n = Date.now();
  if (!S.dev) { loadDevices(); }
  if (n - S.lastPoll >= (S.wsOpen ? 15000 : 5000)) { S.lastPoll = n; loadHealth(); loadSnap(); }
}, 1000);
loadHealth(); loadDevices(); conn(); requestAnimationFrame(loop);
})();