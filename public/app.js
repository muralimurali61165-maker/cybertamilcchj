'use strict';
const $ = (s, el = document) => el.querySelector(s);
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
let state = { user: null, section: 'dashboard', range: 'all', from: '', to: '', boot: null, sse: null };

async function api(path, opts = {}) {
  const res = await fetch(path, { headers: { 'Content-Type': 'application/json' }, ...opts,
    body: opts.body ? JSON.stringify(opts.body) : undefined });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) { const e = new Error(data.error || 'Request failed (' + res.status + ')');
    e.explain = data.explain || null; e.steps = data.steps || null; throw e; }
  return data;
}
function toast(msg, err = false) {
  const t = $('#toast'); t.textContent = msg; t.className = 'toast' + (err ? ' err' : ''); t.hidden = false;
  clearTimeout(t._h); t._h = setTimeout(() => { t.hidden = true; }, 3800);
}
const rangeQS = () => state.range === 'custom'
  ? `range=custom&from=${state.from}&to=${state.to}` : `range=${state.range}`;
const fmtTime = (ts) => ts ? new Date(ts).toLocaleString('en-IN', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' }) : '—';
const money = (n, cur) => (cur === 'INR' ? '₹' : (cur || '') + ' ') + Number(n || 0).toLocaleString('en-IN', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
function statusPill(s) {
  const map = { connected: 'green', linked: 'green', verified: 'green', sent: 'green', active: 'green',
    error: 'red', failed: 'red', unverified: 'grey', skipped: 'grey', pending: 'blue', join_request: 'blue' };
  const cls = map[s] === 'green' ? '' : (map[s] || 'grey');
  return `<span class="pill ${cls}">${esc(String(s).replace(/_/g, ' '))}</span>`;
}
function openModal(html) { $('#modalCard').innerHTML = html; $('#modal').hidden = false; }
function closeModal() { $('#modal').hidden = true; }
$('#modal').addEventListener('click', (e) => { if (e.target.id === 'modal') closeModal(); });
function formModal(title, sub, fields, submitLabel, onSubmit) {
  openModal(`<h2>${esc(title)}</h2><p class="muted">${esc(sub)}</p>
  <form class="form" id="modalForm"><div class="form-grid">
  ${fields.map((f) => f.type === 'checkbox'
    ? `<label class="check full"><input type="checkbox" name="${f.name}" ${f.value ? 'checked' : ''}> ${esc(f.label)}</label>`
    : f.type === 'select'
      ? `<label class="${f.full ? 'full' : ''}">${esc(f.label)}<select name="${f.name}">${f.options.map((o) => `<option value="${esc(o.value)}" ${String(o.value) === String(f.value ?? '') ? 'selected' : ''}>${esc(o.label)}</option>`).join('')}</select></label>`
      : f.type === 'textarea'
        ? `<label class="full">${esc(f.label)}<textarea name="${f.name}" rows="3" placeholder="${esc(f.placeholder || '')}">${esc(f.value || '')}</textarea></label>`
        : `<label class="${f.full ? 'full' : ''}">${esc(f.label)}<input name="${f.name}" type="${f.type || 'text'}" value="${esc(f.value ?? '')}" placeholder="${esc(f.placeholder || '')}" ${f.required ? 'required' : ''}></label>`).join('')}
  </div><div class="actions"><button type="submit" class="btn primary">${esc(submitLabel)}</button>
  <button type="button" class="btn" onclick="closeModal()">Cancel</button></div></form>`);
  $('#modalForm').onsubmit = async (e) => {
    e.preventDefault();
    const fd = new FormData(e.target); const data = {};
    for (const f of fields) data[f.name] = f.type === 'checkbox' ? fd.get(f.name) === 'on' : (fd.get(f.name) ?? '');
    const btn = e.target.querySelector('[type=submit]'); btn.disabled = true; btn.textContent = 'Working…';
    try { await onSubmit(data); closeModal(); }
    catch (err) { toast(err.message, true); btn.disabled = false; btn.textContent = submitLabel; }
  };
}
window.closeModal = closeModal;
async function confirmAction(title, text, label, fn) {
  openModal(`<h2>${esc(title)}</h2><p class="muted">${esc(text)}</p>
    <div class="actions"><button class="btn danger-soft" id="confirmYes">${esc(label)}</button>
    <button class="btn" onclick="closeModal()">Cancel</button></div>`);
  $('#confirmYes').onclick = async () => { try { await fn(); closeModal(); } catch (e) { toast(e.message, true); } };
}
const loading = () => { $('#content').innerHTML = '<div class="loading"><div class="spinner"></div>Loading…</div>'; };
const empty = (emoji, text) => `<div class="empty"><span class="big-emoji">${emoji}</span>${esc(text)}</div>`;

/* ---------- navigation ---------- */
const NAV = [
  ['ANALYTICS & TRACKING', [['dashboard', '▦', 'Dashboard & Funnel'], ['campaigns', '◎', 'Campaign Breakdown'],
    ['meta-actual', '⇄', 'Meta vs Actual'], ['journeys', '🧭', 'User Journeys']]],
  ['MANAGEMENT', [['pages', '▤', 'Landing Pages'], ['bots', '🤖', 'Telegram Bots'], ['channels', '📣', 'Telegram Channels']]],
  ['META MANAGEMENT', [['facebook', 'f', 'Facebook Connect'], ['pixel', '∞', 'Pixel & CAPI Settings'],
    ['audiences', '👥', 'Audiences'], ['capi-logs', '☁', 'CAPI Event Logs']]],
  ['INTEGRATIONS & SYSTEM', [['diagnostics', '🧠', 'Smart Diagnostics'], ['media', '🎬', 'Media Library'],
    ['url-builder', '🔗', 'Campaign URL Builder'], ['reports', '📊', 'Reports & Analytics'], ['settings', '⚙', 'System Settings']]]
];
const TITLES = { dashboard: 'Dashboard & Attribution Funnel', campaigns: 'Campaign Breakdown', 'meta-actual': 'Meta vs Actual',
  journeys: 'User Journeys', pages: 'Landing Pages', bots: 'Telegram Bots', channels: 'Telegram Channels',
  pixel: 'Pixel & CAPI Settings', 'capi-logs': 'CAPI Event Logs', 'url-builder': 'Campaign URL Builder',
  reports: 'Reports & Analytics', settings: 'System Settings', diagnostics: 'Smart Diagnostics 🧠',
  facebook: 'Facebook Connect', media: 'Media Library', audiences: 'Audiences' };
function renderNav() {
  $('#nav').innerHTML = NAV.map(([group, items]) =>
    `<div class="nav-group">${group}</div>` + items.map(([key, icon, label]) =>
      `<button class="nav-item ${state.section === key ? 'active' : ''}" data-section="${key}"><span>${icon}</span>${label}</button>`).join('')
  ).join('');
  document.querySelectorAll('.nav-item').forEach((b) => b.onclick = () => go(b.dataset.section));
}
async function go(section) {
  state.section = section;
  const seq = (state.navSeq = (state.navSeq || 0) + 1);
  $('#pageTitle').textContent = TITLES[section];
  renderNav(); closeSidebar(); loading();
  window.scrollTo({ top: 0, behavior: 'smooth' });
  try {
    await VIEWS[section]();
    /* A slower earlier view must never paint over the section the user picked last */
    if (seq !== state.navSeq) return go(state.section);
  } catch (e) {
    if (seq === state.navSeq) $('#content').innerHTML = `<div class="card">${empty('⚠️', e.message)}</div>`;
  }
}
function closeSidebar() { $('#sidebar').classList.remove('open'); $('#scrim').classList.remove('show'); }
$('#menuBtn').onclick = () => { $('#sidebar').classList.add('open'); $('#scrim').classList.add('show'); };
$('#scrim').onclick = closeSidebar;
$('#rangeGroup').addEventListener('click', (e) => {
  const b = e.target.closest('[data-range]'); if (!b) return;
  state.range = b.dataset.range;
  document.querySelectorAll('#rangeGroup button').forEach((x) => x.classList.toggle('active', x === b));
  go(state.section);
});
$('#customBtn').onclick = () => {
  state.from = $('#fromDate').value; state.to = $('#toDate').value;
  if (!state.from || !state.to) return toast('Pick both From and To dates', true);
  state.range = 'custom';
  document.querySelectorAll('#rangeGroup button').forEach((x) => x.classList.remove('active'));
  go(state.section);
};
$('#refreshBtn').onclick = () => go(state.section);
if (localStorage.getItem('mt_theme') === 'dark') document.body.classList.add('dark');
$('#themeBtn').onclick = () => {
  const dark = document.body.classList.toggle('dark');
  localStorage.setItem('mt_theme', dark ? 'dark' : 'light');
  $('#themeBtn').textContent = dark ? '☀️' : '🌙';
};
if (document.body.classList.contains('dark')) $('#themeBtn').textContent = '☀️';
$('#urlBuilderBtn').onclick = () => go('url-builder');
$('#createPageBtn').onclick = () => { go('pages').then(() => setTimeout(() => { const b = $('#newPageBtn'); if (b) b.click(); }, 350)); };
$('#logoutBtn').onclick = async () => { await api('/api/auth/logout', { method: 'POST' }); location.reload(); };
$('#resetBtn').onclick = () => formModal('Reset Tracking Data',
  'This permanently deletes visitors, clicks, joins, leaves, CAPI logs and synced insights. Bots, channels, pages and settings are kept.',
  [{ name: 'confirm', label: 'Type RESET to confirm', required: true },
   { name: 'password', label: 'Your admin password', type: 'password', required: true }],
  'Reset Data', async (d) => { await api('/api/reset', { method: 'POST', body: d }); toast('Tracking data reset'); go('dashboard'); });

/* ---------- charts ---------- */
function barChart(series) {
  const max = Math.max(1, ...series.map((d) => Math.max(d.visitors, d.clicks, d.joins)));
  const h = (n) => Math.max(2, Math.round((n / max) * 128));
  return `<div class="legend"><span><i style="background:#0a84ff"></i>Visitors</span>
    <span><i style="background:#f59e0b"></i>Telegram Clicks</span><span><i style="background:#22c55e"></i>Verified Joins</span></div>
  <div class="chart">${series.map((d) => `<div class="col" title="${d.date}: ${d.visitors} visitors, ${d.clicks} clicks, ${d.joins} joins">
    <div class="bars"><div class="bar" style="height:${h(d.visitors)}px;background:#0a84ff"></div>
    <div class="bar" style="height:${h(d.clicks)}px;background:#f59e0b"></div>
    <div class="bar" style="height:${h(d.joins)}px;background:#22c55e"></div></div>
    <small>${d.date.slice(5)}</small></div>`).join('')}</div>`;
}
function liveList(items) {
  if (!items.length) return empty('📡', 'No activity yet. Share a campaign URL and events will appear here live.');
  return items.map((i) => `<div class="live-item"><span class="live-dot ${esc(i.status)}"></span>
    <span>${esc(i.message)}</span><time>${fmtTime(i.ts)}</time></div>`).join('');
}

/* ---------- views ---------- */
const VIEWS = {};
VIEWS.dashboard = async () => {
  const d = await api('/api/dashboard?' + rangeQS());
  const m = d.metrics, s = d.setup;
  const stepDefs = [
    ['STEP 1 • FIRST STEP', '🤖', '1. Connect Telegram Bot', 'Create a bot on @BotFather and save the token. The bot auto-detects channel member joins.', 'bots'],
    ['STEP 2 • SECOND STEP', '📣', '2. Link Telegram Channel', 'Make your bot an Administrator in your Telegram channel, then enter the Channel Chat ID & link here.', 'channels'],
    ['STEP 3 • THIRD STEP', '▤', '3. Create Landing Page', 'Build your high-converting page, select your linked channel & bot, and publish it.', 'pages'],
    ['STEP 4 • FINAL STEP', '∞', '4. Connect Meta Ads & CAPI', 'Add Meta Pixel ID, CAPI Token & Ad Account ID for server conversions and real-time CPJ calculation.', 'pixel']
  ];
  $('#content').innerHTML = `
  <div class="card">
    <div class="roadmap-head"><div>
      <span class="kicker">▦ STEP-BY-STEP SETUP ROADMAP</span>
      <h2>How To Launch Your Funnel in 4 Sequential Steps</h2>
      <p class="muted" style="margin:4px 0 0">Always follow this exact order: Bot → Channel → Landing Page → Meta Ads. Each step enables the next one.</p>
    </div>
    <div class="progress"><b>${s.completed} of 4 Completed</b> <span style="float:right" class="muted">${s.percent}%</span>
      <div class="bar"><div class="fill" style="width:${s.percent}%"></div></div></div></div>
    <div class="steps">${stepDefs.map(([k, icon, title, desc, target], i) => `
      <div class="step ${s.steps[i].done ? '' : 'pending'}">
        <div class="step-top"><span>${k}</span>${s.steps[i].done ? '<span class="pill">● Connected</span>' : '<span class="pill blue">○ Pending</span>'}</div>
        <div class="step-icon">${icon}</div><h3>${title}</h3><p>${desc}</p>
        <button class="btn ${s.steps[i].done ? '' : 'primary'}" onclick="go('${target}')">${s.steps[i].done ? '✓ ' + esc(s.steps[i].label) : esc(s.steps[i].label)}</button>
      </div>`).join('')}</div>
  </div>

  <div class="section-head"><h2>▦ Funnel Conversion Metrics</h2><span>Live visitor traffic &amp; conversion milestones</span></div>
  <div class="grid grid-4">
    ${metric('LANDING VISITORS', m.visitors, `∞ ${m.uniqueVisitors} unique visitors`, '👥')}
    ${metric('TELEGRAM CLICKS', m.telegramClicks, `${m.landingCvr}% Landing CTR`, '✈️')}
    ${metric('VERIFIED JOINS', m.verifiedJoins, `${m.joinCvr}% Join CVR · ${m.attributedJoins} attributed · ${m.unattributedJoins} unattributed`, '✅')}
    ${metric('META CAPI REPORTED', m.capiSent, `☁ ${m.capiFailed} failed · deduplicated sync`, '☁️')}
  </div>

  <div class="section-head"><h2>💰 Unit Economics &amp; Meta Ad Spend</h2>
    <span>${m.insightsSyncedAt ? 'Synced ' + fmtTime(m.insightsSyncedAt) : 'Connect Meta & sync insights for spend'}</span></div>
  <div class="grid grid-3">
    ${metric('META AD SPEND', money(m.spend, m.currency), m.insightsSyncedAt ? `${m.impressions.toLocaleString()} impressions · ${m.metaClicks} link clicks` : 'Set Ad Account ID & sync to load spend', '💳')}
    <div class="metric highlight"><div class="label" style="color:var(--green)">⚡ KEY AD METRIC</div>
      <div class="label" style="margin-top:4px">TRUE COST PER JOIN (CPJ)</div>
      <div class="value">${m.verifiedJoins ? money(m.costPerJoin, m.currency) : '—'}</div>
      <div class="sub">${m.verifiedJoins ? 'Based on verified joins only' : '⚠ Awaiting ad spend & joins'}</div></div>
    ${metric('CHANNEL LEAVES', m.channelLeaves, `↓ ${m.dropoutRate}% member dropouts`, '🚪')}
  </div>
  <div class="grid grid-4" style="margin-top:14px">
    ${metric('COST PER CLICK (CPC)', money(m.cpc, m.currency), 'Meta link clicks', '🖱️')}
    ${metric('COST PER ACQUISITION (CPA)', money(m.cpa, m.currency), 'Per verified join', '🎯')}
    ${metric('REVENUE (EST.)', money(m.revenue, m.currency), 'Set revenue/join in System Settings', '📈')}
    ${metric('ROAS', m.roas ? m.roas + 'x' : '—', 'Revenue ÷ ad spend', '🔁')}
  </div>

  <div class="grid grid-2" style="margin-top:18px">
    <div class="card"><h3>📊 Last 14 Days</h3>${barChart(d.series)}</div>
    <div class="card"><h3>📡 Live Conversion Pipeline</h3><div id="liveFeed">${liveList(d.live)}</div></div>
  </div>`;
  function metric(label, value, sub, icon) {
    return `<div class="metric"><div class="label">${label}</div><div class="m-icon">${icon}</div>
      <div class="value">${value}</div><div class="sub">${esc(sub)}</div></div>`;
  }
};
window.go = go;

VIEWS.campaigns = async () => {
  const d = await api('/api/campaigns?' + rangeQS());
  const maxJoins = Math.max(1, ...d.campaigns.map((c) => c.verifiedJoins));
  $('#content').innerHTML = `
  <div class="card"><h3>📊 Daily Performance (14 days)</h3>${barChart(d.series)}</div>
  ${d.campaigns.length ? `<div class="card"><h3>🏆 Campaign Comparison — Verified Joins</h3>
    ${[...d.campaigns].sort((a, b) => b.verifiedJoins - a.verifiedJoins).map((c) => `
    <div class="compare-row"><span><b>${esc(c.campaign)}</b></span>
      <span class="compare-bar"><i style="width:${Math.round((c.verifiedJoins / maxJoins) * 100)}%"></i></span>
      <span>${c.verifiedJoins} joins · ${c.telegramClicks} clicks</span></div>`).join('')}</div>` : ''}
  <div class="card"><h2>Campaign Breakdown</h2>
  <p class="muted">Meta metrics come from Marketing API sync; landing views, Telegram clicks and verified joins are tracked by this engine.</p>
  ${d.campaigns.length ? `<div class="table-wrap"><table><thead><tr>
    <th>Campaign</th><th>Impr.</th><th>Reach</th><th>Link Clicks</th><th>CTR</th><th>CPC</th><th>CPM</th><th>Spend</th>
    <th>Landing Views</th><th>TG Clicks</th><th>Verified Joins</th><th>CPJ</th><th>Conv. Rate</th></tr></thead>
    <tbody>${d.campaigns.map((c) => `<tr><td><b>${esc(c.campaign)}</b>${c.adsetName ? `<br><small class="muted">${esc(c.adsetName)}</small>` : ''}</td>
      <td>${c.impressions.toLocaleString()}</td><td>${c.reach.toLocaleString()}</td><td>${c.linkClicks}</td>
      <td>${c.ctr}%</td><td>${money(c.cpc, d.currency)}</td><td>${money(c.cpm, d.currency)}</td><td>${money(c.spend, d.currency)}</td>
      <td>${c.landingViews}</td><td>${c.telegramClicks}</td><td><b>${c.verifiedJoins}</b></td>
      <td>${c.verifiedJoins ? money(c.costPerJoin, d.currency) : '—'}</td><td>${c.conversionRate}%</td></tr>`).join('')}
    </tbody></table></div>` : empty('◎', 'No campaign data yet. Create a tracking URL, run ads, and sync Meta insights.')}
  <div class="actions"><button class="btn" onclick="go('url-builder')">🔗 Build Campaign URL</button>
  <a class="btn" href="/api/reports?type=daily&format=csv&${rangeQS()}">⬇ Export Daily CSV</a></div></div>`;
};

VIEWS['meta-actual'] = async () => {
  const d = await api('/api/meta-vs-actual?' + rangeQS());
  $('#content').innerHTML = `
  <div class="card"><h2>Meta Reported vs Actual Tracked</h2>
  <p class="muted">${d.insightsSyncedAt ? 'Meta insights last synced ' + fmtTime(d.insightsSyncedAt) : 'Meta insights not synced yet — go to Pixel & CAPI Settings → Sync Meta Insights.'}</p>
  <div class="table-wrap"><table><thead><tr><th>Metric</th><th>Meta Reported</th><th>Actual (This Engine)</th><th>Difference</th><th>Note</th></tr></thead>
  <tbody>${d.rows.map((r) => { const diff = Math.round((r.actual - r.meta) * 100) / 100;
    const f = (n) => r.money ? money(n, d.currency) : n;
    return `<tr><td><b>${esc(r.label)}</b></td><td>${f(r.meta)}</td><td><b>${f(r.actual)}</b></td>
    <td>${diff === 0 ? '—' : `<span class="pill ${diff > 0 ? '' : 'red'}">${diff > 0 ? '+' : ''}${f(diff)}</span>`}</td>
    <td class="muted">${esc(r.note)}</td></tr>`; }).join('')}</tbody></table></div></div>
  <div class="grid grid-2">
    <div class="card"><h3>☁ CAPI Event Match</h3>
      <div class="metric" style="box-shadow:none"><div class="label">DELIVERY SUCCESS</div>
      <div class="value">${d.capi.matchQuality}%</div>
      <div class="sub">${d.capi.sent} sent · ${d.capi.failed} failed · ${d.capi.total} total events (browser/server deduplicated by event_id)</div></div></div>
    <div class="card"><h3>⚠ Tracking Discrepancies</h3>
      ${d.discrepancies.length ? d.discrepancies.map((x) => `<p>• ${esc(x)}</p>`).join('') : '<p class="muted">No discrepancies detected in this range. 🎉</p>'}
    </div>
  </div>`;
};

VIEWS.journeys = async () => {
  const d = await api('/api/journeys?limit=60');
  $('#content').innerHTML = `<div class="card"><h2>User Journeys</h2>
  <p class="muted">Ad click → landing visit → Telegram CTA → unique invite link → bot-verified join → CAPI conversion. Clicks are never counted as joins.</p>
  <input class="search-box" id="journeySearch" placeholder="🔍 Search visitor, page, campaign, status…">
  ${d.journeys.length ? `<div class="table-wrap"><table><thead><tr><th>Visitor</th><th>Landing Page</th><th>Campaign / UTM</th>
    <th>Visited</th><th>TG Click</th><th>Join Status</th><th>Journey</th></tr></thead><tbody>
    ${d.journeys.map((j, i) => `<tr><td><code>${esc(j.visitorKey)}</code><br><small class="muted">${j.consent ? 'consent ✓' : 'no consent'}${j.fbclid ? ' · fbclid ✓' : ''}</small></td>
      <td>${esc(j.page)}</td><td>${esc(j.utm.utm_campaign || j.utm.campaign_id || '—')}<br><small class="muted">${esc([j.utm.utm_source, j.utm.utm_medium].filter(Boolean).join(' / '))}</small></td>
      <td>${fmtTime(j.ts)}</td><td>${j.clickTs ? fmtTime(j.clickTs) : '—'}</td>
      <td>${statusPill(j.joinStatus === 'verified' ? 'verified' : j.joinStatus)}</td>
      <td><button class="btn small" onclick="document.getElementById('tl${i}').hidden=!document.getElementById('tl${i}').hidden">Timeline</button>
      <div class="timeline" id="tl${i}" hidden>${j.timeline.map((t) =>
        `<div class="${t.done ? 'done' : ''}">${esc(t.step)}${t.ts ? ' · ' + fmtTime(t.ts) : ''}</div>`).join('')}</div></td></tr>`).join('')}
    </tbody></table></div>` : empty('🧭', 'No visitors yet. Publish a landing page and send traffic to its campaign URL.')}
  </div>`;
  const search = $('#journeySearch');
  if (search) search.oninput = () => {
    const q = search.value.toLowerCase();
    document.querySelectorAll('#content tbody tr').forEach((row) => {
      row.style.display = row.textContent.toLowerCase().includes(q) ? '' : 'none';
    });
  };
};

VIEWS.pages = async () => {
  const d = await api('/api/pages');
  const base = d.publicUrl || location.origin;
  $('#content').innerHTML = `<div class="card"><h2>Landing Pages</h2>
  <p class="muted">Each page has independent tracking, consent banner, Meta Pixel and unique-invite Telegram attribution.</p>
  <div class="actions" style="margin:0 0 16px"><button class="btn primary" id="newPageBtn">＋ Create Landing Page</button>
  <span class="muted" style="font-weight:700">Templates:</span>
  <button class="btn small" data-template="vip">👑 VIP Channel</button>
  <button class="btn small" data-template="signals">📈 Free Signals</button>
  <button class="btn small" data-template="course">🎓 Free Course</button></div>
  ${d.items.length ? `<div class="table-wrap"><table><thead><tr><th>Page</th><th>URL</th><th>Status</th>
    <th>Visitors</th><th>Clicks</th><th>Joins</th><th>Actions</th></tr></thead><tbody>
    ${d.items.map((pg) => `<tr><td><b>${esc(pg.name)}</b><br><small class="muted">${esc(pg.headline)}</small></td>
      <td><a href="/p/${esc(pg.slug)}" target="_blank" rel="noopener">/p/${esc(pg.slug)}</a></td>
      <td>${pg.active ? '<span class="pill">● Live</span>' : '<span class="pill grey">Inactive</span>'}</td>
      <td>${pg.stats.visitors}</td><td>${pg.stats.clicks}</td><td><b>${pg.stats.joins}</b></td>
      <td><div class="actions" style="margin:0">
        <button class="btn small" data-copy="${esc(base + '/p/' + pg.slug)}">Copy URL</button>
        <button class="btn small" data-preview="${esc(pg.slug)}">📱 Preview</button>
        <button class="btn small" data-edit="${pg.id}">Edit</button>
        <button class="btn small" data-dup="${pg.id}">Duplicate</button>
        <button class="btn small" data-toggle="${pg.id}">${pg.active ? 'Deactivate' : 'Activate'}</button>
        <button class="btn small danger-soft" data-del="${pg.id}">Delete</button>
      </div></td></tr>`).join('')}</tbody></table></div>`
    : empty('▤', 'No landing pages yet. Connect a bot + channel first, then create your first page.')}
  </div>`;
  const pageForm = (pg = {}) => formModal(pg.id ? 'Edit Landing Page' : 'Create Landing Page',
    'The CTA button creates a unique one-time Telegram invite per click, so joins match clicks exactly.',
    [{ name: 'name', label: 'Page name (internal)', value: pg.name, required: true, placeholder: 'VIP Channel Funnel' },
     { name: 'slug', label: 'Custom URL slug', value: pg.slug, placeholder: 'vip-join' },
     { name: 'channelId', label: 'Telegram channel', type: 'select', value: pg.channelId,
       options: [{ value: '', label: '— Select channel —' }, ...d.channels.map((c) => ({ value: c.id, label: `${c.name} (${c.chatId})` }))] },
     { name: 'botId', label: 'Telegram bot', type: 'select', value: pg.botId,
       options: [{ value: '', label: '— Channel default bot —' }, ...d.bots.map((b) => ({ value: b.id, label: `${b.name} ${b.username}` }))] },
     { name: 'headline', label: 'Headline', value: pg.headline, full: true, placeholder: 'Join Our Free VIP Telegram Channel 🚀' },
     { name: 'description', label: 'Description', type: 'textarea', value: pg.description, placeholder: 'Daily updates, free signals and community support. Tap below to join instantly.' },
     { name: 'ctaText', label: 'CTA button text', value: pg.ctaText || 'Join Telegram Channel ✈️' },
     { name: 'badge', label: 'Badge text', value: pg.badge, placeholder: '🔥 100% FREE' },
     { name: 'logoUrl', label: 'Logo / image URL', value: pg.logoUrl, placeholder: 'https://…/logo.png' },
     { name: 'accent', label: 'Button colour', type: 'color', value: pg.accent || '#0a84ff' },
     { name: 'footerText', label: 'Footer text', value: pg.footerText, placeholder: 'Free forever · Leave anytime' },
     { name: 'active', label: 'Page is live (published)', type: 'checkbox', value: pg.id ? pg.active : true }],
    pg.id ? 'Save Changes' : 'Create Page',
    async (data) => {
      if (pg.id) await api('/api/pages/' + pg.id, { method: 'PUT', body: data });
      else await api('/api/pages', { method: 'POST', body: data });
      toast('Landing page saved'); go('pages');
    });
  $('#newPageBtn').onclick = () => pageForm();
  const TEMPLATES = {
    vip: { name: 'VIP Channel Funnel', headline: 'Join Our VIP Telegram Channel 👑', badge: '🔥 LIMITED SEATS',
      description: 'Premium updates, early alerts and a private community.\nTap below to join instantly — free entry today.', ctaText: 'Join VIP Channel ✈️', accent: '#0a84ff' },
    signals: { name: 'Free Signals Funnel', headline: 'Get Free Daily Signals on Telegram 📈', badge: '✅ 100% FREE',
      description: 'Daily market updates and free signals straight to your phone.\nNo spam. Leave anytime.', ctaText: 'Get Free Signals ✈️', accent: '#0a9d58' },
    course: { name: 'Free Course Funnel', headline: 'Join the Free Course Community 🎓', badge: '🎁 FREE COURSE',
      description: 'Step-by-step lessons, live doubt sessions and study materials.\nJoin the Telegram community to start learning.', ctaText: 'Join Free Course ✈️', accent: '#7c3aed' }
  };
  document.querySelectorAll('[data-template]').forEach((b) => b.onclick = () => pageForm(TEMPLATES[b.dataset.template]));
  document.querySelectorAll('[data-copy]').forEach((b) => b.onclick = async () => { await navigator.clipboard.writeText(b.dataset.copy); toast('URL copied'); });
  document.querySelectorAll('[data-preview]').forEach((b) => b.onclick = () => {
    openModal(`<h2>📱 Mobile Preview</h2><p class="muted">Exactly what ad visitors see on their phone.</p>
      <div class="preview-frame"><iframe src="/p/${esc(b.dataset.preview)}" title="Landing page preview"></iframe></div>
      <div class="actions"><a class="btn" href="/p/${esc(b.dataset.preview)}" target="_blank" rel="noopener">Open Full Page</a>
      <button class="btn" onclick="closeModal()">Close</button></div>`);
  });
  document.querySelectorAll('[data-edit]').forEach((b) => b.onclick = () => pageForm(d.items.find((x) => x.id === b.dataset.edit)));
  document.querySelectorAll('[data-dup]').forEach((b) => b.onclick = async () => { await api(`/api/pages/${b.dataset.dup}/duplicate`, { method: 'POST', body: {} }); toast('Page duplicated'); go('pages'); });
  document.querySelectorAll('[data-toggle]').forEach((b) => b.onclick = async () => {
    const pg = d.items.find((x) => x.id === b.dataset.toggle);
    await api('/api/pages/' + pg.id, { method: 'PUT', body: { active: !pg.active } }); go('pages');
  });
  document.querySelectorAll('[data-del]').forEach((b) => b.onclick = () =>
    confirmAction('Delete landing page?', 'Tracking history is kept, but the page URL will stop working.', 'Delete Page',
      async () => { await api('/api/pages/' + b.dataset.del, { method: 'DELETE' }); toast('Page deleted'); go('pages'); }));
};

VIEWS.bots = async () => {
  const d = await api('/api/bots');
  $('#content').innerHTML = `<div class="card"><h2>Telegram Bots</h2>
  <p class="muted">Tokens are encrypted on the server (AES-256-GCM) and never shown in the browser again. The bot must be a channel Administrator to detect joins/leaves and create invite links.</p>
  <div class="actions" style="margin:0 0 16px"><button class="btn primary" id="newBotBtn">＋ Connect Bot</button></div>
  ${d.items.length ? `<div class="table-wrap"><table><thead><tr><th>Bot</th><th>Status</th><th>Join Detection</th><th>Last Checked</th><th>Actions</th></tr></thead><tbody>
    ${d.items.map((b) => `<tr><td><b>${esc(b.name)}</b><br><small class="muted">${esc(b.username || '')}</small></td>
      <td>${statusPill(b.status)}<br><small class="muted">${esc(b.statusMessage)}</small></td>
      <td>${b.webhookSet ? '<span class="pill">Webhook active</span>' : '<span class="pill grey">Webhook not set</span>'}
        ${b.pendingUpdates ? `<br><small class="muted">${b.pendingUpdates} pending updates</small>` : ''}
        ${b.webhookError ? `<br><small class="error">${esc(b.webhookError)}</small>` : ''}</td>
      <td>${fmtTime(b.lastCheckedAt)}</td>
      <td><div class="actions" style="margin:0">
        <button class="btn small" data-verify="${b.id}">Verify</button>
        <button class="btn small" data-webhook="${b.id}">Set Webhook</button>
        <button class="btn small" data-poll="${b.id}">Start/Stop Polling</button>
        <button class="btn small danger-soft" data-del="${b.id}">Disconnect</button>
      </div></td></tr>`).join('')}</tbody></table></div>`
    : empty('🤖', 'No bots connected. Create one with @BotFather (/newbot), copy the token, and connect it here.')}
  <p class="muted" style="margin-top:14px">💡 <b>Webhook</b> needs a public HTTPS domain (set <code>PUBLIC_URL</code>). No domain yet? Use <b>Polling</b> — the server asks Telegram for updates directly. Use only one method per bot.</p></div>`;
  $('#newBotBtn').onclick = () => formModal('Connect Telegram Bot', 'Paste the token from @BotFather. It is encrypted immediately.',
    [{ name: 'name', label: 'Bot name (internal)', placeholder: 'Attribution Bot' },
     { name: 'token', label: 'BotFather token', required: true, full: true, placeholder: '123456789:AA…' }],
    'Connect & Verify', async (data) => {
      const r = await api('/api/bots', { method: 'POST', body: data });
      toast(r.item.status === 'connected' ? 'Bot connected: ' + r.item.username : 'Saved, but verification failed: ' + r.item.statusMessage, r.item.status !== 'connected');
      go('bots');
    });
  const act = (attr, fn) => document.querySelectorAll(`[data-${attr}]`).forEach((b) => b.onclick = async () => {
    b.disabled = true;
    try { const r = await fn(b.dataset[attr]); toast(r.message || 'Done'); go('bots'); }
    catch (e) { toast(e.message, true); b.disabled = false; }
  });
  act('verify', (id) => api(`/api/bots/${id}/verify`, { method: 'POST', body: {} }).then((r) => ({ message: r.item.statusMessage })));
  act('webhook', (id) => api(`/api/bots/${id}/webhook`, { method: 'POST', body: {} }));
  act('poll', (id) => api(`/api/bots/${id}/poll`, { method: 'POST', body: {} }));
  document.querySelectorAll('[data-del]').forEach((b) => b.onclick = () =>
    confirmAction('Disconnect bot?', 'Join detection for channels using this bot will stop.', 'Disconnect',
      async () => { await api('/api/bots/' + b.dataset.del, { method: 'DELETE' }); toast('Bot disconnected'); go('bots'); }));
};

VIEWS.channels = async () => {
  const [d, bots, jr, logs] = await Promise.all([api('/api/channels'), api('/api/bots'),
    api('/api/join-requests').catch(() => ({ requests: [] })), api('/api/logs').catch(() => ({ logs: [] }))]);
  $('#content').innerHTML = `<div class="card"><h2>Telegram Channels</h2>
  <p class="muted">Add your bot as a channel <b>Administrator</b> first (with “Invite users” permission), then link the channel by Chat ID. Find the Chat ID by forwarding a channel message to @userinfobot, or from the channel link in Telegram Web (the -100… number).</p>
  <div class="actions" style="margin:0 0 16px"><button class="btn primary" id="newChannelBtn">＋ Link Channel</button></div>
  ${d.items.length ? `<div class="table-wrap"><table><thead><tr><th>Channel</th><th>Chat ID</th><th>Members</th><th>Status</th><th>Actions</th></tr></thead><tbody>
    ${d.items.map((c) => `<tr><td><b>${esc(c.name)}</b><br><small class="muted">${esc(c.username || '')}</small></td>
      <td><code>${esc(c.chatId)}</code></td><td>${c.memberCount ?? '—'}</td>
      <td>${statusPill(c.status)}<br><small class="muted">${esc(c.statusMessage)}</small></td>
      <td><div class="actions" style="margin:0">
        <button class="btn small" data-verify="${c.id}">Verify Admin</button>
        <button class="btn small" data-edit="${c.id}">Edit</button>
        <button class="btn small danger-soft" data-del="${c.id}">Unlink</button>
      </div></td></tr>`).join('')}</tbody></table></div>`
    : empty('📣', 'No channels linked yet.')}
  </div>
  <div class="card"><h3>🙋 Pending Join Requests</h3>
  ${jr.requests.length ? `<div class="table-wrap"><table><thead><tr><th>User</th><th>Channel</th><th>Requested</th><th>Attribution</th><th>Actions</th></tr></thead><tbody>
    ${jr.requests.map((r) => `<tr><td>${r.username ? '@' + esc(r.username) : '<span class="muted">no username</span>'}</td>
      <td>${esc(r.channel)}</td><td>${fmtTime(r.ts)}</td><td>${esc(r.attribution.replace(/_/g, ' '))}</td>
      <td>${r.canAct ? `<button class="btn small green" data-approve="${r.id}">Approve</button>
        <button class="btn small danger-soft" data-decline="${r.id}">Decline</button>` : '<span class="muted">act in Telegram</span>'}</td></tr>`).join('')}
    </tbody></table></div>` : empty('🙋', 'No pending join requests. If your channel uses join requests, they will appear here for one-click approval.')}
  </div>
  <div class="card"><h3>🧾 Recent Bot & Channel Activity</h3>
  ${logs.logs.length ? logs.logs.slice(0, 15).map((l) => `<div class="live-item">
    <span class="live-dot ${l.level === 'error' ? 'failed' : 'sent'}"></span>
    <span><code>${esc(l.action)}</code> ${esc(l.detail)}</span><time>${fmtTime(l.ts)}</time></div>`).join('')
    : empty('🧾', 'No activity yet.')}</div>`;
  document.querySelectorAll('[data-approve],[data-decline]').forEach((b) => b.onclick = async () => {
    const action = b.dataset.approve ? 'approve' : 'decline';
    const id = b.dataset.approve || b.dataset.decline;
    b.disabled = true;
    try { const r = await api(`/api/join-requests/${id}/${action}`, { method: 'POST', body: {} }); toast(r.message); go('channels'); }
    catch (e) { toast(e.message, true); b.disabled = false; }
  });
  const channelForm = (c = {}) => formModal(c.id ? 'Edit Channel' : 'Link Telegram Channel',
    'Verification checks the bot is really an admin — no fake “linked” status.',
    [{ name: 'name', label: 'Channel name', value: c.name, placeholder: 'CYBER TAMILAN VIP' },
     { name: 'chatId', label: 'Channel Chat ID', value: c.chatId, required: true, placeholder: '-1001234567890' },
     { name: 'username', label: 'Public username (optional)', value: c.username, placeholder: '@yourchannel' },
     { name: 'inviteLink', label: 'Fallback invite link (optional)', value: c.inviteLink, full: true, placeholder: 'https://t.me/+…' },
     { name: 'botId', label: 'Bot that tracks this channel', type: 'select', value: c.botId,
       options: bots.items.map((b) => ({ value: b.id, label: `${b.name} ${b.username}` })) }],
    c.id ? 'Save' : 'Link & Verify', async (data) => {
      const r = c.id ? await api('/api/channels/' + c.id, { method: 'PUT', body: data })
                     : await api('/api/channels', { method: 'POST', body: data });
      toast(r.item.statusMessage || 'Saved', r.item.status === 'error'); go('channels');
    });
  $('#newChannelBtn').onclick = () => bots.items.length ? channelForm() : toast('Connect a Telegram bot first (Step 1)', true);
  document.querySelectorAll('[data-edit]').forEach((b) => b.onclick = () => channelForm(d.items.find((x) => x.id === b.dataset.edit)));
  document.querySelectorAll('[data-verify]').forEach((b) => b.onclick = async () => {
    b.disabled = true;
    try { const r = await api(`/api/channels/${b.dataset.verify}/verify`, { method: 'POST', body: {} }); toast(r.item.statusMessage, r.item.status === 'error'); go('channels'); }
    catch (e) { toast(e.message, true); b.disabled = false; }
  });
  document.querySelectorAll('[data-del]').forEach((b) => b.onclick = () =>
    confirmAction('Unlink channel?', 'Landing pages using it will need a new channel.', 'Unlink',
      async () => { await api('/api/channels/' + b.dataset.del, { method: 'DELETE' }); toast('Channel unlinked'); go('channels'); }));
};

VIEWS.pixel = async () => {
  const { meta } = await api('/api/meta-settings');
  const evOptions = ['PageView', 'ViewContent', 'Lead', 'Contact', 'CompleteRegistration', 'Subscribe']
    .map((e) => ({ value: e, label: e }));
  $('#content').innerHTML = `<div class="card"><h2>Pixel &amp; CAPI Settings</h2>
  <p class="muted">Browser Pixel + server Conversions API share the same <code>event_id</code>, so Meta deduplicates them.
  Access tokens are encrypted on the server and never sent to the browser. Leave token fields blank to keep the saved token.</p>
  <p>CAPI status: ${statusPill(meta.capiStatus)} <span class="muted">${esc(meta.capiMessage || '')} ${meta.capiCheckedAt ? '· ' + fmtTime(meta.capiCheckedAt) : ''}</span></p>
  <div class="wizard">
    ${[['Create Meta Business + Ad Account', 'business.facebook.com → create Business account, then Ads Manager → create ad account (currency INR, timezone Asia/Kolkata).', !!meta.adAccountId],
       ['Create Pixel (Dataset)', 'Events Manager → Connect Data Sources → Web → Meta Pixel → name it and copy the Pixel ID into the form below.', !!meta.pixelId],
       ['Generate CAPI Access Token', 'Events Manager → your Pixel → Settings → Conversions API → Generate access token → paste below (stored encrypted).', meta.hasCapiToken],
       ['Ads token for spend sync', 'Business Settings → System Users → add system user, assign ad account, generate token with ads_read → paste below.', meta.hasAdsToken],
       ['Send Test Event + Sync Insights', 'Save settings, click Send Test Event, confirm in Events Manager → Test Events, then Sync Meta Insights.', meta.capiStatus === 'connected']]
      .map(([t, d, done], i) => `<div class="wizard-step ${done ? 'done' : ''}"><span class="n">${done ? '✓' : i + 1}</span>
        <div><b>${t}</b><span>${d}</span></div></div>`).join('')}
  </div>
  <form class="form" id="metaForm"><div class="form-grid">
    <label>Meta Pixel ID<input name="pixelId" value="${esc(meta.pixelId)}" placeholder="123456789012345"></label>
    <label>Ad Account ID<input name="adAccountId" value="${esc(meta.adAccountId)}" placeholder="act_123456789 (numbers only ok)"></label>
    <label class="full">Conversions API Access Token ${meta.hasCapiToken ? '(saved ✓ — paste to replace)' : ''}
      <input name="capiToken" type="password" placeholder="EAAB…" autocomplete="off"></label>
    <label class="full">Ads Access Token for spend sync — needs ads_read ${meta.hasAdsToken ? '(saved ✓ — paste to replace)' : '(optional; CAPI token is tried if empty)'}
      <input name="adsToken" type="password" placeholder="EAAB…" autocomplete="off"></label>
    <label>Business ID<input name="businessId" value="${esc(meta.businessId)}" placeholder="Optional"></label>
    <label>Domain Verification Code<input name="domainVerifyCode" value="${esc(meta.domainVerifyCode || '')}" placeholder="facebook-domain-verification code (optional)"></label>
    <label>Test Event Code<input name="testEventCode" value="${esc(meta.testEventCode)}" placeholder="TEST12345 (Events Manager → Test Events)"></label>
    <label>PageView event<select name="evPageView">${evOptions.map((o) => `<option ${o.value === meta.eventMap.pageView ? 'selected' : ''}>${o.value}</option>`).join('')}</select></label>
    <label>Telegram click event<select name="evClick">${evOptions.map((o) => `<option ${o.value === meta.eventMap.click ? 'selected' : ''}>${o.value}</option>`).join('')}</select></label>
    <label>Verified join event<select name="evJoin">${evOptions.map((o) => `<option ${o.value === meta.eventMap.join ? 'selected' : ''}>${o.value}</option>`).join('')}</select></label>
    <label class="check"><input type="checkbox" name="testMode" ${meta.testMode ? 'checked' : ''}> Test mode (send all CAPI events with Test Event Code)</label>
  </div>
  <div class="actions">
    <button class="btn primary" type="submit">Save Settings</button>
    <button class="btn green" type="button" id="testCapiBtn">Send Test Event</button>
    <button class="btn" type="button" id="syncBtn">Sync Meta Insights (30d)</button>
    <button class="btn" type="button" onclick="go('capi-logs')">View CAPI Logs</button>
    <button class="btn" type="button" id="verifyPixelBtn">✓ Verify Pixel with Meta</button>
    <button class="btn" type="button" id="verifyAccBtn">✓ Verify Ad Account</button>
  </div></form>
  <p class="muted">Where to get these: Meta Events Manager → your Pixel → Settings → Conversions API → Generate access token.
  Ad Account ID is in Ads Manager (act_…). For spend sync, create a System User token in Business Settings with <code>ads_read</code>.</p></div>`;
  $('#metaForm').onsubmit = async (e) => {
    e.preventDefault(); const fd = new FormData(e.target);
    try {
      await api('/api/meta-settings', { method: 'PUT', body: {
        pixelId: fd.get('pixelId'), adAccountId: fd.get('adAccountId'), businessId: fd.get('businessId'),
        testEventCode: fd.get('testEventCode'), testMode: fd.get('testMode') === 'on',
        capiToken: fd.get('capiToken'), adsToken: fd.get('adsToken'),
        domainVerifyCode: fd.get('domainVerifyCode'),
        eventMap: { pageView: fd.get('evPageView'), click: fd.get('evClick'), join: fd.get('evJoin') } } });
      toast('Meta settings saved'); go('pixel');
    } catch (err) { toast(err.message, true); }
  };
  $('#testCapiBtn').onclick = async (e) => {
    e.target.disabled = true;
    try { const r = await api('/api/meta-settings/test', { method: 'POST', body: {} }); toast('Test event: ' + r.message); }
    catch (err) { toast(err.message, true); }
    e.target.disabled = false;
  };
  $('#syncBtn').onclick = async (e) => {
    e.target.disabled = true; e.target.textContent = 'Syncing…';
    try { const r = await api('/api/meta/sync-insights', { method: 'POST', body: { datePreset: 'last_30d' } });
      toast(`Synced ${r.synced} ad rows from Meta`); }
    catch (err) { toast(err.message, true); }
    e.target.disabled = false; e.target.textContent = 'Sync Meta Insights (30d)';
  };

  const explainToast = (e) => toast((e.explain ? e.explain.title + ' — ' + (e.explain.steps[0] || '') : e.message), true);
  const vp = $('#verifyPixelBtn'); if (vp) vp.onclick = async () => {
    vp.disabled = true; vp.textContent = 'Checking with Meta…';
    try { const r = await api('/api/meta/verify-pixel', { method: 'POST', body: {} });
      toast(r.message + (r.pixel.lastFiredTime ? ' Last event: ' + fmtTime(r.pixel.lastFiredTime) : '')); }
    catch (e) { explainToast(e); }
    vp.disabled = false; vp.textContent = '✓ Verify Pixel with Meta'; };
  const va = $('#verifyAccBtn'); if (va) va.onclick = async () => {
    va.disabled = true;
    try { const r = await api('/api/meta/verify-adaccount', { method: 'POST', body: {} }); toast(r.message); }
    catch (e) { explainToast(e); }
    va.disabled = false; };
};
VIEWS['capi-logs'] = async () => {
  const d = await api('/api/capi-logs');
  $('#content').innerHTML = `<div class="card"><h2>CAPI Event Logs</h2>
  <p class="muted">Every server event with delivery status. Failed events can be retried — the same event_id is reused, so Meta deduplicates.</p>
  ${d.logs.length ? `<div class="table-wrap"><table><thead><tr><th>Time</th><th>Event</th><th>Event ID</th><th>Status</th><th>Meta Response</th><th></th></tr></thead><tbody>
    ${d.logs.map((l) => `<tr><td>${fmtTime(l.ts)}</td><td><b>${esc(l.eventName)}</b>${l.test ? ' <span class="pill blue">test</span>' : ''}</td>
      <td><code>${esc(l.eventId)}</code></td><td>${statusPill(l.status)}</td><td class="muted">${esc(l.response)}</td>
      <td>${l.status !== 'sent' ? `<button class="btn small" data-retry="${l.id}">Retry</button>` : ''}</td></tr>`).join('')}
    </tbody></table></div>` : empty('☁️', 'No CAPI events yet. Configure Pixel & CAPI, then send a test event.')}
  </div>`;
  document.querySelectorAll('[data-retry]').forEach((b) => b.onclick = async () => {
    b.disabled = true;
    try { const r = await api(`/api/capi-logs/${b.dataset.retry}/retry`, { method: 'POST', body: {} });
      toast('Retry: ' + r.record.status + ' — ' + r.record.response, r.record.status !== 'sent'); go('capi-logs'); }
    catch (e) { toast(e.message, true); b.disabled = false; }
  });
};

VIEWS['url-builder'] = async () => {
  const d = await api('/api/url-builder');
  $('#content').innerHTML = `<div class="card"><h2>Campaign URL Builder</h2>
  <p class="muted">Generate a tracked URL for each ad. UTM values flow into Campaign Breakdown and User Journeys automatically.
  Tip: in Meta Ads Manager you can use dynamic parameters like <code>utm_campaign={{campaign.name}}&amp;campaign_id={{campaign.id}}&amp;adset_id={{adset.id}}&amp;ad_id={{ad.id}}</code></p>
  <form class="form" id="urlForm"><div class="form-grid">
    <label>Landing page<select name="pageId" required>${d.pages.map((p) => `<option value="${p.id}">${esc(p.name)} (/p/${esc(p.slug)})</option>`).join('')}</select></label>
    <label>Campaign name (utm_campaign)<input name="campaignName" placeholder="VIP_July_Launch" required></label>
    <label>Source (utm_source)<input name="source" value="facebook"></label>
    <label>Medium (utm_medium)<input name="medium" value="cpc"></label>
    <label>Campaign ID<input name="campaignId" placeholder="Optional"></label>
    <label>Ad Set ID<input name="adsetId" placeholder="Optional"></label>
    <label>Ad ID<input name="adId" placeholder="Optional"></label>
    <label>Content (utm_content)<input name="content" placeholder="video_ad_1"></label>
  </div>
  <div class="actions"><button class="btn primary" type="submit">Generate URL</button></div></form>
  <div id="urlOut"></div></div>
  <div class="card"><h3>URL History</h3>
  ${d.history.length ? d.history.map((h) => `<div style="border-bottom:1px solid #eef3f8;padding:10px 0">
    <b>${esc(h.campaignName || h.pageName)}</b> <span class="muted">· ${esc(h.pageName)} · ${fmtTime(h.ts)}</span>
    <code class="url">${esc(h.url)}</code>
    <button class="btn small" data-copy="${esc(h.url)}">Copy</button>
    <button class="btn small danger-soft" data-del="${h.id}">Delete</button></div>`).join('')
    : empty('🔗', 'No URLs generated yet.')}
  </div>`;
  if (!d.pages.length) toast('Create a landing page first', true);
  $('#urlForm').onsubmit = async (e) => {
    e.preventDefault(); const fd = new FormData(e.target);
    try {
      const r = await api('/api/url-builder', { method: 'POST', body: Object.fromEntries(fd.entries()) });
      $('#urlOut').innerHTML = `<code class="url">${esc(r.entry.url)}</code>
        <button class="btn green" id="copyNew">Copy URL</button>`;
      $('#copyNew').onclick = async () => { await navigator.clipboard.writeText(r.entry.url); toast('Campaign URL copied — paste it in your Meta ad'); };
      setTimeout(() => go('url-builder'), 1200);
    } catch (err) { toast(err.message, true); }
  };
  document.querySelectorAll('[data-copy]').forEach((b) => b.onclick = async () => { await navigator.clipboard.writeText(b.dataset.copy); toast('Copied'); });
  document.querySelectorAll('[data-del]').forEach((b) => b.onclick = async () => { await api('/api/url-builder/' + b.dataset.del, { method: 'DELETE' }); go('url-builder'); });
};

VIEWS.reports = async () => {
  const d = await api('/api/reports?type=summary&' + rangeQS());
  const m = d.metrics;
  const types = [['summary', 'Summary'], ['daily', 'Daily (30d)'], ['weekly', 'Weekly (12 weeks)'], ['monthly', 'Monthly (12 months)'], ['pages', 'Landing Pages'], ['joins', 'Telegram Joins'], ['capi', 'Meta CAPI']];
  $('#content').innerHTML = `
  <div class="grid grid-4">
    <div class="metric"><div class="label">VISITORS</div><div class="value">${m.visitors}</div><div class="sub">${m.uniqueVisitors} unique</div></div>
    <div class="metric"><div class="label">TELEGRAM CLICKS</div><div class="value">${m.telegramClicks}</div><div class="sub">${m.landingCvr}% landing CTR</div></div>
    <div class="metric"><div class="label">VERIFIED JOINS</div><div class="value">${m.verifiedJoins}</div><div class="sub">${m.joinCvr}% join CVR</div></div>
    <div class="metric highlight"><div class="label">COST PER JOIN</div><div class="value">${m.verifiedJoins ? money(m.costPerJoin, m.currency) : '—'}</div><div class="sub">Spend ${money(m.spend, m.currency)}</div></div>
  </div>
  <div class="card" style="margin-top:18px"><h2>Export Reports</h2>
  <p class="muted">Exports use the date range selected at the top. Daily report always covers the last 30 days.</p>
  <div class="table-wrap"><table><thead><tr><th>Report</th><th>CSV</th><th>PDF</th></tr></thead><tbody>
  ${types.map(([t, label]) => `<tr><td><b>${label} Report</b></td>
    <td><a class="btn small" href="/api/reports?type=${t}&format=csv&${rangeQS()}">⬇ CSV</a></td>
    <td><a class="btn small" href="/api/reports?type=${t}&format=pdf&${rangeQS()}">⬇ PDF</a></td></tr>`).join('')}
  </tbody></table></div></div>`;
};

VIEWS.settings = async () => {
  const [boot, users, logs] = await Promise.all([api('/api/bootstrap'), api('/api/users'), api('/api/logs')]);
  const s = boot.settings;
  $('#content').innerHTML = `
  <div class="grid grid-2">
    <div class="card"><h2>System Settings</h2>
      <form class="form" id="settingsForm">
        <label>Brand name<input name="brandName" value="${esc(s.brandName)}"></label>
        <label>Currency code<input name="currency" value="${esc(s.currency)}" placeholder="INR / USD"></label>
        <label>Revenue per verified join (for ROAS)<input name="revenuePerJoin" type="number" step="0.01" min="0" value="${s.revenuePerJoin}"></label>
        <label>Telegram Join Method
          <select name="joinMode">
            <option value="direct" ${s.joinMode !== 'request' ? 'selected' : ''}>Direct Join — click pannina udane join (Ads-ku best ✅)</option>
            <option value="request" ${s.joinMode === 'request' ? 'selected' : ''}>Join Request — Admin approve pannina dhaan join</option>
          </select></label>
        <p class="muted">Join Request mode-la user request anuppuvan, Telegram Channels page-la nee Approve pannina dhaan
        channel-kulla varuvan, conversion-um appodhaan count aagum. Tracking rendu mode-layum exact-a work aagum.</p>
        <div class="actions"><button class="btn primary" type="submit">Save Settings</button></div>
      </form>
      <p class="muted">Public URL: <code>${esc(boot.publicUrl || location.origin)}</code>${boot.publicUrl ? '' : ' (set PUBLIC_URL env for webhooks & absolute URLs)'}<br>
      Database: <b>${esc({ mongodb: 'MongoDB Atlas', redis: 'Upstash Redis', file: 'Local JSON file' }[boot.storage] || boot.storage || 'file')}</b>${boot.serverless && boot.storage === 'file' ? ' ⚠ serverless file storage resets — connect MongoDB or Redis' : ''}</p>
      <form class="form" id="passwordForm">
        <label>Current password<input name="currentPassword" type="password" required autocomplete="current-password"></label>
        <label>New password (8+ characters)<input name="newPassword" type="password" required minlength="8" autocomplete="new-password"></label>
        <div class="actions"><button class="btn" type="submit">Change My Password</button></div>
      </form>
      <div class="actions">
        <a class="btn" href="/api/backup">⬇ Download Database Backup</a>
        <button class="btn danger-soft" id="resetBtn2">Reset Tracking Data</button>
      </div>
      <p class="muted">Backup contains encrypted tokens — keep your <code>ENCRYPTION_KEY</code> safe or tokens cannot be restored.</p>
    </div>
    <div class="card"><h2>Admin Users</h2>
      <div class="table-wrap"><table><thead><tr><th>User</th><th>Role</th><th></th></tr></thead><tbody>
      ${users.users.map((u) => `<tr><td><b>${esc(u.name)}</b><br><small class="muted">${esc(u.email)}</small></td>
        <td>${statusPill(u.role === 'admin' ? 'active' : 'pending')} ${esc(u.role)}</td>
        <td>${u.id !== state.user.id ? `<button class="btn small danger-soft" data-deluser="${u.id}">Remove</button>` : '<span class="muted">you</span>'}</td></tr>`).join('')}
      </tbody></table></div>
      <div class="actions"><button class="btn primary" id="newUserBtn">＋ Add User</button></div>
      <p class="muted">Viewers can see analytics but cannot change settings, bots, pages or data.</p>
    </div>
  </div>
  <div class="card"><h3>🧾 Activity &amp; Error Logs</h3>
    ${logs.logs.length ? `<div class="table-wrap"><table><thead><tr><th>Time</th><th>Level</th><th>Action</th><th>Detail</th></tr></thead><tbody>
      ${logs.logs.slice(0, 60).map((l) => `<tr><td>${fmtTime(l.ts)}</td><td>${statusPill(l.level === 'error' ? 'failed' : l.level === 'warn' ? 'pending' : 'sent')} ${esc(l.level)}</td>
      <td><code>${esc(l.action)}</code></td><td class="muted">${esc(l.detail)}</td></tr>`).join('')}
      </tbody></table></div>` : empty('🧾', 'No logs yet.')}
  </div>`;
  $('#settingsForm').onsubmit = async (e) => {
    e.preventDefault(); const fd = new FormData(e.target);
    try { await api('/api/settings', { method: 'PUT', body: Object.fromEntries(fd.entries()) }); toast('Settings saved'); }
    catch (err) { toast(err.message, true); }
  };
  $('#passwordForm').onsubmit = async (e) => {
    e.preventDefault(); const fd = new FormData(e.target);
    try { const r = await api('/api/auth/change-password', { method: 'POST', body: Object.fromEntries(fd.entries()) });
      toast(r.message); e.target.reset(); }
    catch (err) { toast(err.message, true); }
  };
  $('#resetBtn2').onclick = () => $('#resetBtn').click();
  $('#newUserBtn').onclick = () => formModal('Add User', 'Viewers are read-only. Admins can change everything.',
    [{ name: 'name', label: 'Name' }, { name: 'email', label: 'Email', type: 'email', required: true },
     { name: 'password', label: 'Password (8+ chars)', type: 'password', required: true },
     { name: 'role', label: 'Role', type: 'select', options: [{ value: 'viewer', label: 'Viewer (read-only)' }, { value: 'admin', label: 'Admin (full access)' }] }],
    'Create User', async (data) => { await api('/api/users', { method: 'POST', body: data }); toast('User created'); go('settings'); });
  document.querySelectorAll('[data-deluser]').forEach((b) => b.onclick = () =>
    confirmAction('Remove user?', 'They will lose access immediately.', 'Remove',
      async () => { await api('/api/users/' + b.dataset.deluser, { method: 'DELETE' }); toast('User removed'); go('settings'); }));
};

/* ---------- boot / auth ---------- */
async function boot() {
  const status = await api('/api/auth/status');
  if (!status.user) {
    $('#authView').hidden = false; $('#appView').hidden = true;
    if (status.setupNeeded) {
      $('#authTitle').textContent = 'Create Admin Account';
      $('#authSub').textContent = 'First-time setup — this becomes the owner account.';
      $('#nameField').hidden = false; $('#authBtn').textContent = 'Create Account & Enter';
    }
    $('#authForm').onsubmit = async (e) => {
      e.preventDefault(); const fd = new FormData(e.target);
      try {
        const r = await api(status.setupNeeded ? '/api/auth/setup' : '/api/auth/login',
          { method: 'POST', body: Object.fromEntries(fd.entries()) });
        state.user = r.user; state.serverless = !!status.serverless; startApp();
      } catch (err) { $('#authError').textContent = err.message; }
    };
    return;
  }
  state.user = status.user; state.serverless = !!status.serverless; startApp();
}
function startApp() {
  $('#authView').hidden = true; $('#appView').hidden = false;
  const fb = new URLSearchParams(location.search).get('fb');
  if (fb === 'connected') { toast('Facebook connect aayiduchu machi ✅'); go('facebook'); }
  else if (fb === 'error') { toast(new URLSearchParams(location.search).get('msg') || 'Facebook connect fail machi', true); go('facebook'); }
  else go('dashboard');
  if (fb) history.replaceState(null, '', location.pathname);
  if (state.serverless) return; /* SSE live stream needs a long-running server; refresh updates the feed */
  if (state.sse) state.sse.close();
  state.sse = new EventSource('/api/stream');
  state.sse.onmessage = () => {};
  ['visitor', 'click', 'join', 'join_request', 'leave', 'capi'].forEach((type) => {
    state.sse.addEventListener(type, (e) => {
      const feed = $('#liveFeed');
      if (feed && state.section === 'dashboard') {
        try {
          const d = JSON.parse(e.data);
          const div = document.createElement('div');
          div.className = 'live-item';
          div.innerHTML = `<span class="live-dot ${esc(d.status || type)}"></span><span>${esc(d.message || type)}</span><time>now</time>`;
          if (feed.querySelector('.empty')) feed.innerHTML = '';
          feed.prepend(div);
        } catch { /* ignore */ }
      }
    });
  });
}
boot().catch((e) => { document.body.innerHTML = '<div class="loading">⚠️ ' + esc(e.message) + '</div>'; });


/* ---------- v2.0 views: diagnostics, facebook connect, media, audiences ---------- */
const checkIcon = (st) => st === 'ok' ? '✅' : st === 'warn' ? '⚠️' : '❌';
VIEWS.diagnostics = async () => {
  const d = await api('/api/diagnostics');
  const bad = d.checks.filter((c) => c.status !== 'ok');
  $('#content').innerHTML = `
  <div class="card diag-hero">
    <div class="score-ring" style="--p:${d.score}"><b>${d.score}</b><small>HEALTH</small></div>
    <div>
      <h2>🧠 Smart Diagnostics</h2>
      <p class="muted">${bad.length
        ? `Machi, ${bad.length} vishayam attention thevai. Keezha ovvondrum enna problem, eppadi fix pannanum-nu Tanglish-la sollirukken.`
        : 'Ellame super-a work aagudhu machi! 🎉 Oru problem-um illa.'}</p>
      <p class="muted">Last checked: ${fmtTime(d.generatedAt)}</p>
      <div class="actions"><button class="btn primary" onclick="go('diagnostics')">↻ Marubadiyum Check Pannu</button></div>
    </div>
  </div>
  <div class="grid grid-2">
  ${d.checks.map((c) => `<div class="card diag-card ${c.status}">
    <h3>${checkIcon(c.status)} ${esc(c.title)}</h3>
    <p>${esc(c.detail)}</p>
    ${c.steps && c.steps.length ? `<ol class="fix-steps">${c.steps.map((x) => `<li>${esc(x)}</li>`).join('')}</ol>` : ''}
  </div>`).join('')}
  </div>`;
};

VIEWS.facebook = async () => {
  const { meta } = await api('/api/meta-settings');
  $('#content').innerHTML = `
  <div class="card">
    <h2>Facebook Account Connect</h2>
    <p class="muted">Facebook connect pannita, un Ad Accounts + Pixels ellaam inga list aagum machi.
    One-click-la select panni website-oda connect pannikalam. Token secure-a encrypted-a dhaan save aagum.</p>
    <p>Status: ${meta.fbConnected
      ? `<span class="pill">Connected ✓ ${esc(meta.fbUserName || '')}</span> <span class="muted">${fmtTime(meta.fbConnectedAt)}</span>`
      : '<span class="pill grey">Not connected</span>'}</p>
    <form class="form" id="fbAppForm"><div class="form-grid">
      <label>Meta App ID<input name="appId" value="${esc(meta.appId || '')}" placeholder="developers.facebook.com → My Apps"></label>
      <label>Meta App Secret<input name="appSecret" type="password" autocomplete="off"
        placeholder="${meta.hasAppSecret ? 'saved ✓ — paste to replace' : 'App Settings → Basic-la irukkum'}"></label>
    </div>
    <div class="actions">
      <button class="btn" type="submit">Save App Details</button>
      <button class="btn primary" type="button" id="fbConnectBtn">f&nbsp; Connect Facebook</button>
      ${meta.fbConnected ? '<button class="btn danger-soft" type="button" id="fbDiscBtn">Disconnect</button>' : ''}
    </div></form>
    <div class="wizard">
      ${[['Meta App create pannu', 'developers.facebook.com → My Apps → Create App → Business type select pannu'],
         ['App ID + Secret copy pannu', 'App Settings → Basic-la rendu irukkum, mela paste panni Save pannu'],
         ['Redirect URI add pannu', 'App → Facebook Login → Settings → Valid OAuth Redirect URIs-la indha URL podu: ' + location.origin + '/api/facebook/callback'],
         ['Connect Facebook click pannu', 'Login panni permission kodu, apram Ad Account + Pixel inga varum']]
        .map(([t, d], i) => `<div class="wizard-step"><span class="n">${i + 1}</span><div><b>${t}</b><span>${esc(d)}</span></div></div>`).join('')}
    </div>
    <div id="fbAssets"></div>
  </div>`;
  $('#fbAppForm').onsubmit = async (e) => {
    e.preventDefault(); const fd = new FormData(e.target);
    const cur = (await api('/api/meta-settings')).meta;
    await api('/api/meta-settings', { method: 'PUT', body: { ...cur, appId: fd.get('appId'),
      appSecret: fd.get('appSecret'), eventMap: cur.eventMap } });
    toast('App details save aayiduchu machi'); go('facebook');
  };
  $('#fbConnectBtn').onclick = async () => {
    try { const r = await api('/api/facebook/connect-url'); location.href = r.url; }
    catch (e) { toast(e.message, true); }
  };
  const disc = $('#fbDiscBtn');
  if (disc) disc.onclick = async () => { await api('/api/facebook/disconnect', { method: 'POST', body: {} }); toast('Disconnect panniten machi'); go('facebook'); };
  if (meta.fbConnected) {
    try {
      const a = await api('/api/facebook/assets');
      $('#fbAssets').innerHTML = `
        <div class="section-head"><h2>Ad Accounts</h2></div>
        ${a.adAccounts.length ? `<div class="table-wrap"><table><tr><th>Name</th><th>ID</th><th>Currency</th><th></th></tr>
          ${a.adAccounts.map((x) => `<tr><td><b>${esc(x.name)}</b></td><td>${esc(x.id)}</td><td>${esc(x.currency || '')}</td>
          <td><button class="btn small" data-use-acc="${esc(String(x.id).replace(/^act_/, ''))}">Use this account</button></td></tr>`).join('')}</table></div>`
          : empty('📭', 'Ad account edhuvum kedaikala machi.')}
        <div class="section-head"><h2>Pixels</h2></div>
        ${a.pixels.length ? `<div class="table-wrap"><table><tr><th>Pixel</th><th>ID</th><th>Ad Account</th><th>Last Event</th><th></th></tr>
          ${a.pixels.map((x) => `<tr><td><b>${esc(x.name || '')}</b></td><td>${esc(x.id)}</td><td>${esc(x.adAccountName || '')}</td>
          <td>${x.last_fired_time ? fmtTime(x.last_fired_time) : '—'}</td>
          <td><button class="btn small" data-use-px="${esc(x.id)}">Use this Pixel</button></td></tr>`).join('')}</table></div>`
          : empty('📭', 'Pixel edhuvum kedaikala machi. Events Manager-la create pannu.')}`;
      const saveField = async (patch, msg) => {
        const cur = (await api('/api/meta-settings')).meta;
        await api('/api/meta-settings', { method: 'PUT', body: { ...cur, ...patch, eventMap: cur.eventMap } });
        toast(msg);
      };
      document.querySelectorAll('[data-use-acc]').forEach((b) => b.onclick = () =>
        saveField({ adAccountId: b.dataset.useAcc }, 'Ad account connect aayiduchu machi ✅'));
      document.querySelectorAll('[data-use-px]').forEach((b) => b.onclick = () =>
        saveField({ pixelId: b.dataset.usePx }, 'Pixel connect aayiduchu machi ✅ Ippo CAPI token add pannu.'));
    } catch (e) {
      $('#fbAssets').innerHTML = `<div class="card diag-card error"><h3>❌ ${esc(e.explain ? e.explain.title : 'Error')}</h3>
        <p>${esc(e.message)}</p>
        ${e.explain ? `<ol class="fix-steps">${e.explain.steps.map((x) => `<li>${esc(x)}</li>`).join('')}</ol>` : ''}</div>`;
    }
  }
};

VIEWS.media = async () => {
  const { media } = await api('/api/media');
  $('#content').innerHTML = `
  <div class="card">
    <h2>🎬 Media Library</h2>
    <p class="muted">Ad video / image inga upload panni vechuko machi. Ovvoru file-kum oru link varum —
    landing page logo, hero image, illa ad creative reference-ku use pannikalam. Max 2.5 MB per file.</p>
    <div class="actions">
      <label class="btn primary" style="cursor:pointer">⬆ Upload Image / Video
        <input type="file" id="mediaFile" accept="image/*,video/*" hidden></label>
    </div>
    <div id="mediaMsg"></div>
  </div>
  ${media.length ? `<div class="media-grid">${media.map((m) => `
    <div class="card media-card">
      ${m.mime.startsWith('video/')
        ? `<video src="/media/${m.id}" controls preload="metadata"></video>`
        : `<img src="/media/${m.id}" alt="${esc(m.name)}" loading="lazy">`}
      <b title="${esc(m.name)}">${esc(m.name)}</b>
      <span class="muted">${Math.round(m.size / 1024)} KB · ${fmtTime(m.ts)}</span>
      <code class="url">${esc(location.origin + '/media/' + m.id)}</code>
      <div class="actions">
        <button class="btn small" data-copy="${esc(location.origin + '/media/' + m.id)}">Copy Link</button>
        <button class="btn small danger-soft" data-del-media="${m.id}">Delete</button>
      </div>
    </div>`).join('')}</div>`
    : `<div class="card">${empty('🎬', 'Innum media edhuvum illa machi. First video/image upload pannu.')}</div>`}`;
  $('#mediaFile').onchange = (e) => {
    const f = e.target.files[0]; if (!f) return;
    if (f.size > 2.5 * 1024 * 1024) return toast('File romba perusu machi (max 2.5 MB). Compress pannu.', true);
    const rd = new FileReader();
    rd.onload = async () => {
      try { await api('/api/media', { method: 'POST', body: { name: f.name, dataUrl: rd.result } });
        toast('Upload aayiduchu machi ✅'); go('media'); }
      catch (err) { toast(err.message, true); }
    };
    rd.readAsDataURL(f);
  };
  document.querySelectorAll('[data-copy]').forEach((b) => b.onclick = () => {
    navigator.clipboard.writeText(b.dataset.copy).then(() => toast('Link copy aayiduchu machi')); });
  document.querySelectorAll('[data-del-media]').forEach((b) => b.onclick = () =>
    confirmAction('Delete media?', 'Indha file permanent-a delete aayidum machi.', 'Delete', async () => {
      await api('/api/media/' + b.dataset.delMedia, { method: 'DELETE' }); go('media'); }));
};

VIEWS.audiences = async () => {
  const a = await api('/api/audiences');
  $('#content').innerHTML = `<div class="card">
    <h2>👥 Audiences</h2>
    <p class="muted">Un ad account-la irukkura custom audiences machi. Retargeting-ku use pannalam —
    example: landing page vandhu join pannadhavanga.</p>
    ${a.ok
      ? (a.audiences.length
        ? `<div class="table-wrap"><table><tr><th>Name</th><th>Type</th><th>Approx Size</th><th>Status</th></tr>
           ${a.audiences.map((x) => `<tr><td><b>${esc(x.name)}</b></td><td>${esc(x.subtype || '')}</td>
             <td>${x.approximate_count_lower_bound ?? '—'} – ${x.approximate_count_upper_bound ?? '—'}</td>
             <td>${esc((x.delivery_status && x.delivery_status.description) || '—')}</td></tr>`).join('')}</table></div>`
        : empty('👥', 'Audience edhuvum innum create pannala machi. Ads Manager → Audiences-la create pannalam.'))
      : `<div class="diag-card warn" style="border:1px solid var(--line);border-radius:13px;padding:16px">
           <h3>⚠️ ${esc(a.explain ? a.explain.title : a.error || '')}</h3>
           <ol class="fix-steps">${(a.explain ? a.explain.steps : []).map((x) => `<li>${esc(x)}</li>`).join('')}</ol></div>`}
  </div>`;
};
