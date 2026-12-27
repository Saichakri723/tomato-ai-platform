"""Single-page admin UI and observability dashboard served at `/admin`.

Serves a clean single-page HTML dashboard at `/admin` consuming the live
Control Plane APIs for:
  - KPI observability (p50/p95 latency, error rate, cache hit rate, fallback rate, spend)
  - Team CRUD (create team, update budget & routing policy)
  - API key generation (one-time raw key display)
  - Prompt registry (view versions + 1-click zero-deploy promotion)
  - Redacted recent traces
"""

from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter(tags=["admin_dashboard"])

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Tomato AI Platform — Admin Dashboard</title>
  <style>
    :root {
      --bg: #0f172a; --card: #1e293b; --border: #334155;
      --text: #f1f5f9; --muted: #94a3b8; --accent: #f97316;
      --ok: #22c55e; --warn: #eab308; --err: #ef4444;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); padding: 24px; max-width: 1320px; margin: 0 auto; }
    header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px; }
    h1 { font-size: 22px; } h1 span { color: var(--accent); }
    button { background: var(--accent); color: #fff; border: none; padding: 7px 13px; border-radius: 6px; cursor: pointer; font-weight: 600; font-size: 13px; }
    button.secondary { background: #334155; }
    button.small { padding: 4px 9px; font-size: 12px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin-bottom: 22px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px; }
    .label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }
    .val { font-size: 22px; font-weight: 700; margin-top: 6px; }
    section { margin-bottom: 26px; }
    h2 { font-size: 15px; margin-bottom: 10px; color: #e2e8f0; }
    .forms-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 14px; margin-bottom: 22px; }
    form { display: flex; flex-direction: column; gap: 8px; }
    input, select { background: #0f172a; border: 1px solid var(--border); color: var(--text); padding: 8px 10px; border-radius: 6px; font-size: 13px; }
    .row { display: flex; gap: 8px; }
    .row > * { flex: 1; }
    .status-msg { font-size: 12px; margin-top: 4px; color: var(--ok); word-break: break-all; }
    table { width: 100%; border-collapse: collapse; background: var(--card); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; font-size: 13px; }
    th, td { padding: 9px 11px; text-align: left; border-bottom: 1px solid var(--border); vertical-align: middle; }
    th { color: var(--muted); font-weight: 600; background: #0b1220; }
    .pill { padding: 2px 7px; border-radius: 99px; font-size: 11px; font-weight: 600; display: inline-block; margin-right: 3px; }
    .ok { background: rgba(34,197,94,.2); color: var(--ok); }
    .err { background: rgba(239,68,68,.2); color: var(--err); }
    .warn { background: rgba(234,179,8,.2); color: var(--warn); }
    .muted { color: var(--muted); font-size: 12px; }
  </style>
</head>
<body>
  <header>
    <h1><span>Tomato</span> AI Platform — Control & Observability</h1>
    <button onclick="loadAll()">Refresh</button>
  </header>

  <div class="grid">
    <div class="card"><div class="label">Requests (24h)</div><div class="val" id="m-req">-</div></div>
    <div class="card"><div class="label">p50 Latency</div><div class="val" id="m-p50">-</div></div>
    <div class="card"><div class="label">p95 Latency</div><div class="val" id="m-p95">-</div></div>
    <div class="card"><div class="label">Error Rate</div><div class="val" id="m-err">-</div></div>
    <div class="card"><div class="label">Cache Hit Rate</div><div class="val" id="m-cache">-</div></div>
    <div class="card"><div class="label">Fallback Rate</div><div class="val" id="m-fb">-</div></div>
    <div class="card"><div class="label">Total Spend (INR)</div><div class="val" id="m-spend">-</div></div>
    <div class="card"><div class="label">PII Redacted</div><div class="val" id="m-pii">-</div></div>
  </div>

  <div class="forms-grid">
    <div class="card">
      <h2>Create Team</h2>
      <form onsubmit="createTeam(event)">
        <input id="t-name" placeholder="Team name (e.g. Support)" required />
        <div class="row">
          <input id="t-budget" type="number" step="0.01" value="500" placeholder="Budget (INR)" required />
          <select id="t-policy">
            <option value="cheapest">cheapest</option>
            <option value="fastest">fastest</option>
            <option value="best_quality">best_quality</option>
          </select>
        </div>
        <input id="t-topics" placeholder="Blocked topics (comma-separated, e.g. gambling,politics)" />
        <button type="submit">Create Team</button>
        <div class="status-msg" id="t-msg"></div>
      </form>
    </div>

    <div class="card">
      <h2>Generate API Key</h2>
      <form onsubmit="createKey(event)">
        <select id="k-team" required><option value="">Select team...</option></select>
        <div class="row">
          <input id="k-name" value="default-key" placeholder="Key label" required />
          <input id="k-rpm" type="number" value="60" min="1" placeholder="RPM limit" required />
        </div>
        <button type="submit">Issue API Key</button>
        <div class="status-msg" id="k-msg"></div>
      </form>
    </div>
  </div>

  <section>
    <h2>Teams, Budgets & Policies</h2>
    <table>
      <thead><tr><th>Team</th><th>Policy</th><th>Requests</th><th>Tokens</th><th>Spent / Budget (INR)</th><th>p95 (ms)</th><th>Quick Actions</th></tr></thead>
      <tbody id="teams-body"><tr><td colspan="7">Loading...</td></tr></tbody>
    </table>
  </section>

  <section>
    <h2>Prompt Registry (Zero-Deploy Promotion)</h2>
    <table>
      <thead><tr><th>Prompt</th><th>Versions</th><th>Active</th><th>Promote</th></tr></thead>
      <tbody id="prompts-body"><tr><td colspan="4">Loading...</td></tr></tbody>
    </table>
  </section>

  <section>
    <h2>Eval Runs</h2>
    <table>
      <thead><tr><th>Run</th><th>Status</th><th>Prompt</th><th>Model</th><th>Accuracy</th><th>Latency (ms)</th><th>Cost (INR)</th><th>Errors</th></tr></thead>
      <tbody id="evals-body"><tr><td colspan="8">Loading...</td></tr></tbody>
    </table>
  </section>

  <section>
    <h2>Recent Traces (Redacted)</h2>
    <table>
      <thead><tr><th>Request</th><th>Provider / Model</th><th>Policy</th><th>Tokens</th><th>Cost</th><th>Latency</th><th>Flags</th><th>Status</th></tr></thead>
      <tbody id="traces-body"><tr><td colspan="8">Loading...</td></tr></tbody>
    </table>
  </section>

  <script>
    async function createTeam(e) {
      e.preventDefault();
      const topics = document.getElementById('t-topics').value
        .split(',').map(s => s.trim()).filter(Boolean);
      const res = await fetch('/api/teams', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name: document.getElementById('t-name').value.trim(),
          budget_inr: Number(document.getElementById('t-budget').value),
          default_policy: document.getElementById('t-policy').value,
          blocked_topics: topics,
        }),
      });
      const msg = document.getElementById('t-msg');
      if (res.ok) {
        const data = await res.json();
        msg.textContent = 'Created team: ' + data.name;
        document.getElementById('t-name').value = '';
        loadAll();
      } else {
        msg.style.color = 'var(--err)';
        msg.textContent = 'Error: ' + await res.text();
      }
    }

    async function createKey(e) {
      e.preventDefault();
      const res = await fetch('/api/keys', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          team_id: document.getElementById('k-team').value,
          name: document.getElementById('k-name').value.trim(),
          rpm_limit: Number(document.getElementById('k-rpm').value),
        }),
      });
      const msg = document.getElementById('k-msg');
      if (res.ok) {
        const data = await res.json();
        msg.style.color = 'var(--ok)';
        msg.textContent = 'Copy key now (shown once): ' + data.api_key;
      } else {
        msg.style.color = 'var(--err)';
        msg.textContent = 'Error: ' + await res.text();
      }
    }

    async function updateTeamPolicy(teamId, policy) {
      await fetch('/api/policies/' + teamId, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ default_policy: policy }),
      });
      loadAll();
    }

    async function bumpBudget(teamId, currentBudget) {
      const next = prompt('New INR budget:', String(currentBudget));
      if (next === null || isNaN(Number(next))) return;
      await fetch('/api/budgets/' + teamId, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ budget_inr: Number(next) }),
      });
      loadAll();
    }

    async function promotePrompt(promptId, versionId) {
      if (!versionId) return;
      const res = await fetch(`/api/prompts/${promptId}/promote/${versionId}`, { method: 'POST' });
      if (res.ok) loadAll();
    }

    // Escape API data before it goes into innerHTML (model names come from callers).
    function esc(v) {
      if (typeof v === 'string') return v.replace(/[&<>"']/g, c => '&#' + c.charCodeAt(0) + ';');
      if (Array.isArray(v)) return v.map(esc);
      if (v && typeof v === 'object') return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, esc(x)]));
      return v;
    }

    async function loadAll() {
      const [sum, spendRows, teams, prompts, traces, runs] = await Promise.all([
        fetch('/api/analytics/summary?hours=24').then(r => r.json()).catch(() => null),
        fetch('/api/analytics/spend-by-team?hours=24').then(r => r.json()).then(esc).catch(() => []),
        fetch('/api/teams').then(r => r.json()).then(esc).catch(() => []),
        fetch('/api/prompts').then(r => r.json()).then(esc).catch(() => []),
        fetch('/api/analytics/traces?limit=25').then(r => r.json()).then(esc).catch(() => []),
        fetch('/api/evals/runs').then(r => r.json()).then(esc).catch(() => []),
      ]);

      if (sum) {
        document.getElementById('m-req').textContent = sum.total_requests;
        document.getElementById('m-p50').textContent = sum.p50_latency_ms + ' ms';
        document.getElementById('m-p95').textContent = sum.p95_latency_ms + ' ms';
        document.getElementById('m-err').textContent = (sum.error_rate * 100).toFixed(1) + '%';
        document.getElementById('m-cache').textContent = (sum.cache_hit_rate * 100).toFixed(1) + '%';
        document.getElementById('m-fb').textContent = (sum.fallback_rate * 100).toFixed(1) + '%';
        document.getElementById('m-spend').textContent = 'Rs. ' + sum.total_spend_inr.toFixed(4);
        document.getElementById('m-pii').textContent = sum.pii_redactions;
      }

      const spendById = Object.fromEntries((spendRows || []).map(r => [r.team_id, r]));
      const select = document.getElementById('k-team');
      const prevVal = select.value;
      select.innerHTML = '<option value="">Select team...</option>' +
        (teams || []).map(t => `<option value="${t.id}">${t.name}</option>`).join('');
      if (prevVal) select.value = prevVal;

      document.getElementById('teams-body').innerHTML = (teams || []).map(t => {
        const s = spendById[t.id] || { requests: 0, window_tokens: 0, p95_latency_ms: 0 };
        return `
        <tr>
          <td><strong>${t.name}</strong></td>
          <td>
            <select onchange="updateTeamPolicy('${t.id}', this.value)">
              <option value="cheapest" ${t.default_policy==='cheapest'?'selected':''}>cheapest</option>
              <option value="fastest" ${t.default_policy==='fastest'?'selected':''}>fastest</option>
              <option value="best_quality" ${t.default_policy==='best_quality'?'selected':''}>best_quality</option>
            </select>
          </td>
          <td>${s.requests}</td>
          <td>${s.window_tokens}</td>
          <td>Rs. ${Number(t.spent_inr).toFixed(2)} / ${Number(t.budget_inr).toFixed(2)}</td>
          <td>${s.p95_latency_ms}</td>
          <td><button class="small secondary" onclick="bumpBudget('${t.id}', ${Number(t.budget_inr)})">Edit Budget</button></td>
        </tr>`;
      }).join('') || '<tr><td colspan="7">No teams yet</td></tr>';

      document.getElementById('prompts-body').innerHTML = (prompts || []).map(p => {
        const versions = p.versions || [];
        const active = versions.find(v => v.id === p.active_version_id);
        const options = versions.map(v => `<option value="${v.id}" ${v.id===p.active_version_id?'selected':''}>v${v.version}</option>`).join('');
        return `
        <tr>
          <td><strong>${p.name}</strong><div class="muted">${p.description || ''}</div></td>
          <td>${versions.length}</td>
          <td>${active ? '<span class="pill ok">v'+active.version+'</span>' : '-'}</td>
          <td>
            ${versions.length ? `<div class="row"><select id="pv-${p.id}">${options}</select><button class="small" onclick="promotePrompt('${p.id}', document.getElementById('pv-${p.id}').value)">Promote</button></div>` : '<span class="muted">No versions</span>'}
          </td>
        </tr>`;
      }).join('') || '<tr><td colspan="4">No prompts registered yet</td></tr>';

      document.getElementById('evals-body').innerHTML = (runs || []).flatMap(run => {
        const rows = Object.values(run.summary || {}).filter(r => r.model);
        const head = `<td>${run.id.slice(0, 8)}</td><td>${run.status}</td>`;
        if (!rows.length) return [`<tr>${head}<td colspan="6">-</td></tr>`];
        return rows.map(r => `<tr>${head}<td>${r.prompt_version}</td><td>${r.model}</td><td>${(r.avg_accuracy * 100).toFixed(0)}%</td><td>${r.avg_latency_ms}</td><td>${r.total_cost_inr.toFixed(5)}</td><td>${r.errors}/${r.cases}</td></tr>`);
      }).join('') || '<tr><td colspan="8">No eval runs yet</td></tr>';

      document.getElementById('traces-body').innerHTML = (traces || []).map(tr => {
        const flags = [
          tr.cache_hit ? '<span class="pill ok">CACHE</span>' : '',
          tr.fallback_used ? '<span class="pill warn">FALLBACK</span>' : '',
          tr.pii_redacted_count > 0 ? `<span class="pill warn">PII:${tr.pii_redacted_count}</span>` : '',
          tr.schema_repaired ? '<span class="pill warn">REPAIRED</span>' : '',
        ].filter(Boolean).join(' ') || '-';
        const stCls = tr.status_code >= 400 ? 'err' : 'ok';
        return `
        <tr>
          <td>${tr.request_id}</td>
          <td>${tr.provider || '-'} / ${tr.routed_model || tr.requested_model}</td>
          <td>${tr.routing_policy || '-'}</td>
          <td>${tr.total_tokens}</td>
          <td>Rs. ${tr.cost_inr.toFixed(5)}</td>
          <td>${tr.latency_ms} ms</td>
          <td>${flags}</td>
          <td><span class="pill ${stCls}">${tr.status_code}</span></td>
        </tr>`;
      }).join('') || '<tr><td colspan="8">No traces yet</td></tr>';
    }
    loadAll();
    setInterval(loadAll, 10000);
  </script>
</body>
</html>
"""


@router.get("/admin", response_class=HTMLResponse)
async def admin_dashboard():
    return HTMLResponse(content=DASHBOARD_HTML)
