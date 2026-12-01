/* RiskBricks — Fraud Decisioning Studio (demo front end).
   Reads data/demo.json, produced on Databricks by notebooks 01–04 (or locally by tests/local_run.py).
   Everything shown is computed from that bundle; "Genie" steps replay precomputed results. */

const TABS = [
  ["sources", "Data Sources"], ["variables", "Variable Builder"], ["abt", "ABT Builder"],
  ["fe", "Feature Engineering"], ["model", "Scorecard"], ["deploy", "Strategy & Deploy"]];
const SCHEMA = "workspace.riskbricks_demo";
const S = {
  tab: "sources", done: {}, profiled: false, selSources: new Set(), openSource: "card_authorizations",
  generated: [], current: null,
  abt: { networks: ["Mastercard"], channels: ["CNP", "CP"], perf: 60, built: false, excl: { ff: true, immature: true, test: true } },
  fe: { model: "A", sub: "sel", sel: { A: new Set(), B: new Set() }, varName: null, cuts: {}, maxBins: 5, fitted: false },
  sc: { model: "A", registered: {} },
  dep: { sub: "strategy", cut: {}, sample: 0, impactVar: "cnt_cnp_small_10m" },
  objs: [],
};
let D = null;

/* ---------------- helpers ---------------- */
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const fmt = (n, d = 0) => n == null || Number.isNaN(n) ? "—" : Number(n).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
const pct = (x, d = 1) => x == null ? "—" : (x * 100).toFixed(d) + "%";
const esc = s => String(s ?? "").replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const sleep = ms => new Promise(r => setTimeout(r, ms));
function toast(msg) { const t = $("#toast"); t.textContent = msg; t.classList.add("on"); clearTimeout(t._h); t._h = setTimeout(() => t.classList.remove("on"), 2600); }
function strengthChip(s) { const c = { "Very strong": "vs", "Strong": "s", "Medium": "m", "Weak": "w", "Not predictive": "np" }[s] || "np"; return `<span class="chip ${c}">${s}</span>`; }
function strengthOf(iv) { return iv < .02 ? "Not predictive" : iv < .1 ? "Weak" : iv < .3 ? "Medium" : iv < .5 ? "Strong" : "Very strong"; }
function modeChip(m) { return `<span class="chip ${m === "STREAMING" ? "stream" : m === "CDC" ? "cdc" : "batch"}">${m}</span>`; }
function hl(sql) {
  return esc(sql)
    .replace(/(--[^\n]*)/g, '<span class="c">$1</span>')
    .replace(/'([^'\n]*)'/g, `<span class="s">'$1'</span>`)
    .replace(/\b(SELECT|FROM|WHERE|AND|OR|CASE|WHEN|THEN|ELSE|END|AS|OVER|PARTITION BY|ORDER BY|RANGE|ROWS|BETWEEN|PRECEDING|CURRENT ROW|UNBOUNDED|LEFT JOIN|JOIN|ON|IN|IS|NULL|NOT|SUM|AVG|MAX|MIN|COUNT|NULLIF|COALESCE|INTERVAL|DAYS|CREATE|OR REPLACE|FUNCTION|RETURNS|RETURN|TABLE|INT|DOUBLE|STRING|def|return|if|elif|else|import|None|is|in|for)\b/g, '<span class="kw">$1</span>')
    .replace(/\b(\d+(\.\d+)?)\b/g, '<span class="n">$1</span>');
}
function addObj(kind, name) { if (!S.objs.find(o => o.name === name)) { S.objs.push({ kind, name }); renderSide(); } }
function markDone(tab) { S.done[tab] = true; renderSide(); }
const isNL = v => D.nl_variables.some(x => x.name === v);

/* ---------------- shell ---------------- */
function renderShell() {
  $("#tabs").innerHTML = TABS.map(([k, l], i) => `<button data-t="${k}" class="${S.tab === k ? "on" : ""}"><span class="tn">${i + 1}</span>${l}</button>`).join("");
  $$("#tabs button").forEach(b => b.onclick = () => go(b.dataset.t));
  $$(".tab").forEach(s => s.classList.toggle("on", s.id === "tab-" + S.tab));
  renderSide();
}
function renderSide() {
  $("#steps").innerHTML = TABS.map(([k, l], i) => `<li data-t="${k}" class="${S.tab === k ? "on" : ""} ${S.done[k] ? "done" : ""}"><span class="n">${S.done[k] ? "✓" : i + 1}</span>${l}</li>`).join("");
  $$("#steps li").forEach(li => li.onclick = () => go(li.dataset.t));
  const base = [{ kind: "SRC", name: `${S.selSources.size || 0} source tables selected` }, { kind: "FS", name: "fs_txn_features" }];
  $("#objs").innerHTML = [...base, ...S.objs].map(o => `<div><span class="k">${o.kind}</span><code>${esc(o.name)}</code></div>`).join("");
}
function go(t) { S.tab = t; renderShell(); RENDER[t](); window.scrollTo(0, 0); }

/* =========================================================
   1. DATA SOURCES
   ========================================================= */
const SRC_META = {
  card_authorizations: { role: "Event stream", grain: "authorization", key: "txn_id", entity: "card_token → customer_id", time: "txn_ts", fresh: "12 s ago", via: "Kafka → Lakeflow Declarative Pipeline", use: true },
  pos_terminal_events: { role: "Event stream", grain: "card-present authorization", key: "txn_id", entity: "terminal_id, merchant_id", time: "event_ts", fresh: "14 s ago", via: "Kafka (acquirer feed) → Lakeflow", use: true },
  customer_profile: { role: "Profile snapshot", grain: "customer", key: "customer_id", entity: "card_token", time: "_commit_ts", fresh: "3 min ago", via: "Oracle CUST_MASTER → Lakeflow Connect (CDC)", use: true },
  digital_device_sessions: { role: "Event stream", grain: "digital event", key: "session_id", entity: "customer_id, device_id", time: "event_ts", fresh: "9 s ago", via: "Digital banking events → Kafka → Lakeflow", use: true },
  account_change_events: { role: "Change log", grain: "account change", key: "change_id", entity: "customer_id", time: "change_ts", fresh: "3 min ago", via: "Oracle ACCT_CHANGE_LOG → Lakeflow Connect (CDC)", use: true },
  fraud_confirmed_cases: { role: "Label source (target)", grain: "fraud case", key: "case_id", entity: "txn_id", time: "confirmed_ts", fresh: "today 02:10", via: "Case management + network chargebacks, daily batch", use: false, label: true },
};
const DECOYS = [
  { name: "branch_locations", rows: 412, mode: "BATCH", role: "Reference", note: "No transaction-level entity — not used for fraud variables" },
  { name: "marketing_campaign_responses", rows: 18220, mode: "BATCH", role: "Marketing", note: "Low relevance to payment fraud; contains marketing PII" },
];
const SEMANTIC = {
  card_token: "Card identifier · masked (PCI)", customer_id: "Customer key", txn_id: "Transaction key", amount_usd: "Amount (USD)",
  txn_ts: "Event time", mcc: "Merchant category code", channel: "CNP / CP indicator", device_id: "Device fingerprint",
  entry_mode: "POS entry mode", pin_verified: "Cardholder verification", ip_country: "Geo (IP)", change_type: "Account change type",
  case_status: "Target candidate", confirmed_ts: "Label time (late-arriving)", fraud_type: "Fraud typology", event_type: "Digital event type",
  home_state: "Customer geography", credit_limit: "Credit line", tenure_months: "Relationship tenure", terminal_state: "Terminal geography",
};

function renderSources() {
  const el = $("#tab-sources");
  const srcs = Object.entries(D.sources);
  el.innerHTML = `
  <div class="row" style="align-items:center;margin-bottom:6px">
    <div><p class="h1">Data sources in Unity Catalog</p>
    <p class="lead mb0">Everything ingested by Lakeflow lands here: streams from Kafka, CDC from the Oracle core, and batch labels from case management. Pick what the data scientists can build variables on.</p></div>
    <div style="flex:none;display:flex;gap:8px">
      <button class="btn o" id="btn-profile">${S.profiled ? "✓ Profiled by Genie" : "✦ Auto-detect with Genie"}</button>
      <button class="btn p" id="btn-use">Use selected (${S.selSources.size}) →</button>
    </div>
  </div>
  <div id="profile-box"></div>
  <div class="card">
    <div class="row" style="align-items:baseline"><h3>${SCHEMA}</h3><span class="note right">${srcs.length + DECOYS.length} tables · ${fmt(srcs.reduce((a, [, v]) => a + v.rows, 0))} rows</span></div>
    <div class="src-grid mt">
      ${srcs.map(([n, v]) => {
        const m = SRC_META[n];
        return `<div class="src ${S.openSource === n ? "on" : ""}" data-n="${n}">
          <input type="checkbox" class="ck" data-ck="${n}" ${S.selSources.has(n) ? "checked" : ""} ${m.label ? "disabled title='Label source — used in the ABT Builder'" : ""}>
          <div class="nm">${n}</div>
          <div class="meta">${modeChip(v.mode)} &nbsp;${fmt(v.rows)} rows · ${v.columns.length} cols · <span class="fresh">● ${m.fresh}</span></div>
          ${S.profiled ? `<div class="det"><b>${m.role}</b> · grain: ${m.grain}<br>key <code>${m.key}</code> · entity <code>${m.entity}</code><br>time <code>${m.time}</code> · ${esc(m.via)}${m.label ? "<br><b style='color:#b06d00'>→ Target candidate: case_status = CONFIRMED_FRAUD</b>" : ""}</div>`
            : `<div class="det muted">Not profiled yet</div>`}
        </div>`;
      }).join("")}
      ${DECOYS.map(d => `<div class="src off"><input type="checkbox" class="ck" disabled><div class="nm">${d.name}</div>
        <div class="meta">${modeChip(d.mode)} &nbsp;${fmt(d.rows)} rows</div>
        <div class="det ${S.profiled ? "" : "muted"}">${S.profiled ? `<b>${d.role}</b> · ${d.note}` : "Not profiled yet"}</div></div>`).join("")}
    </div>
  </div>
  <div class="row">
    <div class="card" style="flex:1.6">${sourceDetail(S.openSource)}</div>
    <div class="card" style="flex:1">${entityMap()}</div>
  </div>`;
  $$(".src[data-n]", el).forEach(c => c.onclick = e => { if (e.target.matches("input")) return; S.openSource = c.dataset.n; renderSources(); });
  $$("[data-ck]", el).forEach(c => c.onchange = () => { c.checked ? S.selSources.add(c.dataset.ck) : S.selSources.delete(c.dataset.ck); renderSources(); renderSide(); });
  $("#btn-profile").onclick = profileSources;
  $("#btn-use").onclick = () => { if (!S.selSources.size) return toast("Select at least one source"); markDone("sources"); go("variables"); };
}
async function profileSources() {
  if (S.profiled) return;
  const box = $("#profile-box");
  const steps = ["Reading table and column metadata from Unity Catalog", "Sampling 10,000 rows per table on the serverless SQL warehouse",
    "Detecting grain, keys and entities (card_token, customer_id, txn_id, device_id)", "Classifying ingestion: 3 streaming, 2 CDC, 1 batch",
    "Finding the label: fraud_confirmed_cases.case_status (arrives 3–60 days late)", "Flagging PCI columns: card_token is masked by a column mask"];
  box.innerHTML = `<div class="card"><div class="genie"><div class="av">G</div><div class="bubble"><b>Genie is profiling ${SCHEMA}</b><div class="prog" id="pp"></div></div></div></div>`;
  for (const s of steps) { $("#pp").insertAdjacentHTML("beforeend", `<div class="ok">${s}</div>`); await sleep(380); }
  S.profiled = true;
  Object.entries(SRC_META).forEach(([n, m]) => m.use && S.selSources.add(n));
  renderSources(); renderSide();
  toast("6 fraud-relevant sources found · 5 suggested for variables, 1 as the target");
}
function sourceDetail(n) {
  const v = D.sources[n];
  const cols = v.columns;
  const prev = v.preview.slice(0, 5);
  const show = cols.slice(0, 9).map(c => c.name);
  return `<h3><code>${n}</code> ${modeChip(v.mode)}</h3>
  <p class="sub">${esc(SRC_META[n].via)} · ${v.min_ts ? `${v.min_ts.slice(0, 10)} → ${v.max_ts.slice(0, 10)}` : ""}</p>
  <div style="overflow:auto"><table class="t"><thead><tr>${show.map(c => `<th>${c}</th>`).join("")}</tr></thead>
  <tbody>${prev.map(r => `<tr>${show.map(c => `<td>${esc(c === "card_token" ? "tok_****" + String(r[c]).slice(-4) : String(r[c] ?? "null").replace("T", " ").slice(0, 19))}</td>`).join("")}</tr>`).join("")}</tbody></table></div>
  ${S.profiled ? `<div class="mt"><b style="font-size:12px">Detected meaning</b><div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:6px">${cols.filter(c => SEMANTIC[c.name]).map(c => `<span class="pill"><code>${c.name}</code> · ${SEMANTIC[c.name]}</span>`).join("")}</div></div>` : ""}`;
}
function entityMap() {
  const boxes = [["card_authorizations", 170, 24], ["pos_terminal_events", 78, 100], ["fraud_confirmed_cases", 262, 100], ["customer_profile", 170, 165], ["digital_device_sessions", 78, 236], ["account_change_events", 262, 236]];
  const links = [[170, 38, 78, 86, "txn_id"], [170, 38, 262, 86, "txn_id"], [170, 38, 170, 151, "card_token"], [170, 179, 78, 222, "customer_id"], [170, 179, 262, 222, "customer_id"]];
  return `<h3>How the sources connect</h3><p class="sub">Entities Genie resolved across sources. Variables are computed per card or per customer, as of each authorization.</p>
  <svg viewBox="0 0 340 260" width="100%" style="max-height:300px">
    ${links.map(([x1, y1, x2, y2, l]) => `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="#9aa6b8" stroke-dasharray="3 3"/><text x="${(x1 + x2) / 2 + 4}" y="${(y1 + y2) / 2 + 3}" font-size="9" fill="#6b7280">${l}</text>`).join("")}
    ${boxes.map(([n, x, y]) => `<g><rect x="${x - 76}" y="${y - 14}" width="152" height="28" rx="6" fill="${n === "card_authorizations" ? "#e8f0fe" : n === "fraud_confirmed_cases" ? "#fdf3dc" : "#f7f9fc"}" stroke="#cfd5df"/><text x="${x}" y="${y + 4}" text-anchor="middle" font-size="10" font-family="ui-monospace,Menlo,monospace">${n}</text></g>`).join("")}
  </svg>`;
}

/* =========================================================
   2. VARIABLE BUILDER
   ========================================================= */
const LIBRARY = [
  ["cnt_txn_1h", "Authorizations on the card in the last hour", "fraud_ds · v3"], ["sum_amt_24h", "Spend on the card in the last 24 h", "fraud_ds · v3"],
  ["cnt_merchants_24h", "Distinct merchants in 24 h", "fraud_ds · v2"], ["cnt_declines_24h", "Prior declines in 24 h", "fraud_ds · v2"],
  ["amt_zscore_90d", "Amount z-score vs the card's 90-day history", "fraud_ds · v4"], ["device_age_days", "Days since the device was registered", "digital_risk · v1"],
  ["utilization_30d", "30-day spend / credit limit", "credit_risk · v5"], ["cnt_acct_changes_7d", "Account changes in the last 7 days", "fraud_ds · v1"],
  ["cnt_failed_logins_24h", "Failed digital logins in 24 h", "digital_risk · v2"], ["foreign_ip_session_24h", "Session from a non-US IP in 24 h", "digital_risk · v2"],
  ["device_emulator", "Device flagged as emulator", "digital_risk · v1"], ["is_magstripe_or_keyed", "Magstripe or key-entered at POS", "fraud_ds · v2"],
  ["pin_verified", "PIN verified at POS", "fraud_ds · v1"], ["terminal_out_of_state", "Terminal outside the home state", "fraud_ds · v2"], ["hour_of_day", "Local hour of the authorization", "fraud_ds · v1"]];

function matchPrompt(p) {
  const t = p.toLowerCase();
  const score = v => {
    const words = { cnt_cnp_small_10m: ["card-not-present", "cnp", "under", "small", "$5", "10 min", "testing", "minutes", "number"],
      days_since_contact_change: ["phone", "email", "change", "days since", "contact", "takeover"],
      is_new_device_30d: ["device", "new", "first", "registered", "30 days"],
      amt_ratio_mcc_90d: ["average", "merchant category", "ratio", "compared", "90", "mcc", "spike"] }[v.name];
    return words.reduce((a, w) => a + (t.includes(w) ? 1 : 0), 0);
  };
  return [...D.nl_variables].sort((a, b) => score(b) - score(a))[0];
}
function renderVariables() {
  const el = $("#tab-variables");
  const srcList = [...S.selSources];
  el.innerHTML = `
  <p class="h1">Create variables in plain English</p>
  <p class="lead">Describe the behaviour. Genie writes point-in-time SQL against the sources you picked, Databricks computes it on the full history, and the definition is saved once in the shared variable library that production reads.</p>
  <div class="row" style="align-items:flex-start">
    <div style="flex:2">
      <div class="card">
        <div class="genie"><div class="av">G</div><div style="flex:1">
          <textarea class="inp" id="nl" rows="2" placeholder="e.g. Number of card-not-present transactions under $5 on this card in the last 10 minutes">${esc(S.lastPrompt || "")}</textarea>
          <div class="ex">${D.nl_variables.map((v, i) => `<button data-ex="${i}">${esc(v.prompt)}</button>`).join("")}</div>
          <div style="display:flex;justify-content:space-between;align-items:center;margin-top:10px">
            <span class="note">Using: ${srcList.length ? srcList.map(s => `<code>${s}</code>`).join(", ") : "<i>no sources selected — go back to step 1</i>"}</span>
            <button class="btn p" id="gen">✦ Generate variable</button>
          </div></div></div>
      </div>
      <div id="gen-out">${S.current ? varResult(S.current) : ""}</div>
    </div>
    <div class="card lib" style="flex:1">
      <h3>Variable library</h3><p class="sub">Shared across fraud, credit and digital risk teams · ${LIBRARY.length + S.generated.length} variables</p>
      ${S.generated.map(n => `<div class="it"><span><code>${n}</code> <span class="chip new">NEW</span></span><span class="note">you · v1</span></div>`).join("")}
      ${LIBRARY.map(([n, d, o]) => `<div class="it" title="${esc(d)}"><code>${n}</code><span class="note">${o}</span></div>`).join("")}
    </div>
  </div>`;
  $$("[data-ex]", el).forEach(b => b.onclick = () => { $("#nl").value = D.nl_variables[+b.dataset.ex].prompt; });
  $("#gen").onclick = generateVar;
  bindVarResult();
}
async function generateVar() {
  const p = $("#nl").value.trim();
  if (!p) return toast("Describe the variable first");
  S.lastPrompt = p;
  const v = matchPrompt(p);
  const out = $("#gen-out");
  const steps = [`Reading metadata for ${v.sources.join(", ")}`, `Resolving entity: ${v.sql.includes("customer_id") ? "customer_id" : "card_token"}, time column: txn_ts`,
    "Writing point-in-time SQL (only events before each authorization)", `Running on ${fmt(D.feature_store.rows)} authorizations · serverless SQL warehouse`, "Profiling against the fraud label"];
  out.innerHTML = `<div class="card"><div class="genie"><div class="av">G</div><div class="bubble"><b>Building “${esc(p)}”</b><div class="prog" id="gp"></div></div></div></div>`;
  for (const s of steps) { $("#gp").insertAdjacentHTML("beforeend", `<div class="ok">${s}</div>`); await sleep(420); }
  S.current = v.name;
  out.innerHTML = varResult(v.name);
  bindVarResult();
}
function varResult(name) {
  const v = D.nl_variables.find(x => x.name === name), p = D.nl_profiles[name];
  const added = S.generated.includes(name);
  const full = `-- ${v.prompt}\n-- Pattern: ${v.pattern} · sources: ${v.sources.join(", ")}\nSELECT txn_id, txn_ts,\n  ${v.sql.replace(/\n/g, "\n  ")} AS ${v.name}\nFROM ${SCHEMA}.card_authorizations  -- joined to ${v.sources.slice(1).join(", ") || "itself"} as of txn_ts`;
  const lbl = b => b.lo === b.hi ? fmt(b.lo, b.lo % 1 ? 1 : 0) : `${fmt(b.lo, b.lo % 1 ? 1 : 0)}–${fmt(b.hi, b.hi % 1 ? 1 : 0)}`;
  return `<div class="card">
    <div class="row" style="align-items:center"><div><h3><code>${v.name}</code> ${added ? '<span class="chip s">In feature store</span>' : ""}</h3>
      <p class="sub mb0">${esc(v.prompt)} · <b>${v.pattern}</b></p></div>
      <div style="flex:none;display:flex;gap:8px"><button class="btn" id="v-uc">View in Unity Catalog</button>
      <button class="btn g" id="v-add" ${added ? "disabled" : ""}>${added ? "✓ Added" : "Add to feature store"}</button></div></div>
    <div class="mt" style="display:grid;grid-template-columns:minmax(0,1.25fr) minmax(0,1fr);gap:14px">
      <div><pre class="code">${hl(full)}</pre>
        <p class="note">Point-in-time: windows end at the authorization, so training sees exactly what the authorization engine would have seen. The same definition is what runs in production.</p></div>
      <div class="chartbox"><h4>Distribution and fraud rate (ABT, ${fmt(D.abt.rows)} authorizations)</h4>${profileChart(p, lbl)}
        ${p.missing_pct > 0 ? `<p class="note">Missing for ${pct(p.missing_pct)} of authorizations (no change on record)${p.missing_fraud_rate != null ? ` · fraud rate when missing ${pct(p.missing_fraud_rate, 2)}` : ""}.</p>` : ""}</div>
    </div>
    <h4 style="margin:12px 0 6px;font-size:12px">Highest values in the data</h4>
    <table class="t"><thead><tr><th>txn_id</th><th>txn_ts</th><th>channel</th><th class="num">amount</th><th class="num">${v.name}</th><th>confirmed fraud</th></tr></thead>
    <tbody>${p.sample.map(r => `<tr><td class="mono">${r.txn_id}</td><td>${String(r.txn_ts).replace("T", " ").slice(0, 19)}</td><td>${r.channel}</td><td class="num">$${fmt(r.amount_usd, 2)}</td><td class="num">${fmt(r[v.name], 2)}</td><td>${r.target_fraud ? '<span class="flag r">fraud</span>' : "no"}</td></tr>`).join("")}</tbody></table>
  </div>`;
}
function bindVarResult() {
  const a = $("#v-add"); if (!a) return;
  a.onclick = () => { S.generated.push(S.current); addObj("VAR", S.current); toast(`${S.current} saved to variable_registry and computed into fs_txn_features`); markDone("variables"); renderVariables(); };
  $("#v-uc").onclick = () => toast(`Lineage: ${D.nl_variables.find(x => x.name === S.current).sources.join(" + ")} → fs_txn_features.${S.current}`);
}
function profileChart(p, lbl) {
  const B = p.buckets, W = 420, H = 170, pad = 30, bw = (W - pad * 2) / B.length;
  const maxN = Math.max(...B.map(b => b.n)), maxR = Math.max(...B.map(b => b.fraud_rate)) * 1.15 || 1;
  const pts = B.map((b, i) => [pad + i * bw + bw / 2, H - 28 - (b.fraud_rate / maxR) * (H - 50)]);
  return `<svg viewBox="0 0 ${W} ${H}" width="100%">
    ${B.map((b, i) => { const h = Math.max(2, Math.sqrt(b.n / maxN) * (H - 50)); return `<rect x="${pad + i * bw + 6}" y="${H - 28 - h}" width="${bw - 12}" height="${h}" fill="#dbe7fb"/><text x="${pad + i * bw + bw / 2}" y="${H - 14}" font-size="9.5" text-anchor="middle" fill="#4b5563">${lbl(b)}</text><text x="${pad + i * bw + bw / 2}" y="${H - 2}" font-size="8.5" text-anchor="middle" fill="#8a94a6">${fmt(b.n)}</text>`; }).join("")}
    <polyline points="${pts.map(p => p.join(",")).join(" ")}" fill="none" stroke="#d93025" stroke-width="2"/>
    ${pts.map((q, i) => `<circle cx="${q[0]}" cy="${q[1]}" r="3.5" fill="#d93025"/><text x="${q[0]}" y="${q[1] - 7}" font-size="9.5" text-anchor="middle" fill="#d93025">${pct(B[i].fraud_rate, B[i].fraud_rate < .01 ? 2 : 1)}</text>`).join("")}
    <text x="${pad}" y="10" font-size="9.5" fill="#8a94a6">bars: authorizations (sqrt scale) · line: fraud rate</text>
  </svg>`;
}

/* =========================================================
   3. ABT BUILDER
   ========================================================= */
function abtOption() {
  const key = (a) => [...a].sort().join(",");
  return D.abt_options.find(o => key(o.networks) === key(S.abt.networks) && key(o.channels) === key(S.abt.channels) && o.perf_days === S.abt.perf);
}
function abtName() {
  const n = S.abt.networks.length === 2 ? "all" : S.abt.networks[0] === "Mastercard" ? "mc" : "visa";
  const c = S.abt.channels.length === 2 ? "" : "_" + S.abt.channels[0].toLowerCase();
  return `abt_payment_fraud_${n}${c}_${S.abt.perf}d`;
}
function abtSQL() {
  const q = a => a.map(x => `'${x}'`).join(", ");
  return `-- ${abtName()} · generated by RiskBricks ABT Builder
CREATE OR REPLACE TABLE ${SCHEMA}.${abtName()} AS
SELECT f.*,                                     -- ${D.feature_store.columns.length - 9} variables from the feature store
  CASE WHEN k.case_status = 'CONFIRMED_FRAUD'
        AND k.confirmed_ts <= f.txn_ts + INTERVAL ${S.abt.perf} DAYS THEN 1 ELSE 0 END AS target_fraud,
  CASE WHEN f.txn_ts < '2026-09-01' THEN 'train' ELSE 'oot' END AS sample
FROM ${SCHEMA}.fs_txn_features f                -- point-in-time features, keyed by txn_id
LEFT JOIN ${SCHEMA}.fraud_confirmed_cases k ON f.txn_id = k.txn_id
WHERE f.txn_ts >= '2026-06-01' AND f.txn_ts < '2026-10-31'
  AND f.card_network IN (${q(S.abt.networks)})
  AND f.channel IN (${q(S.abt.channels)})${S.abt.excl.ff ? `
  AND COALESCE(k.case_status, '') <> 'FRIENDLY_FRAUD'   -- exclude disputes / friendly fraud` : ""}${S.abt.excl.immature ? `
  AND f.txn_ts <= TIMESTAMP '2026-12-01' - INTERVAL ${S.abt.perf} DAYS  -- only mature outcomes` : ""}`;
}
function renderABT() {
  const el = $("#tab-abt"); const o = abtOption();
  const seg = (name, vals, cur, multi) => `<div class="seg" data-seg="${name}">${vals.map(v => `<button data-v="${v}" class="${(multi ? cur.includes(v) : cur == v) ? "on" : ""}">${v}${name === "perf" ? " days" : ""}</button>`).join("")}</div>`;
  const cap = p => { const x = D.abt_options.find(z => z.perf_days === p && z.networks.join() === S.abt.networks.join() && z.channels.join() === S.abt.channels.join()); return x ? pct(x.labels_captured, 0) : "—"; };
  el.innerHTML = `
  <p class="h1">Analytical base table</p>
  <p class="lead">Define who is in the model, what counts as fraud and how long to wait for the outcome. Databricks joins the population to the feature store as of each authorization.</p>
  <div class="row" style="align-items:flex-start">
    <div style="flex:1">
      <div class="card"><h3>1 · Target population</h3><p class="sub">Which authorizations the model is for</p>
        <label class="f">Card network</label>${seg("networks", ["Mastercard", "Visa"], S.abt.networks, true)}
        <label class="f mt">Channel</label>${seg("channels", ["CNP", "CP"], S.abt.channels, true)}
        <div class="row mt"><div><label class="f">Observation start</label><input class="inp" value="2026-06-01" readonly></div><div><label class="f">Observation end</label><input class="inp" value="2026-10-31" readonly></div></div>
        <label class="f mt">Exclusions</label><div class="checks">
          <label><input type="checkbox" data-ex="ff" ${S.abt.excl.ff ? "checked" : ""}> Friendly fraud / disputes</label>
          <label><input type="checkbox" data-ex="immature" ${S.abt.excl.immature ? "checked" : ""}> Immature outcomes</label>
          <label><input type="checkbox" data-ex="test" ${S.abt.excl.test ? "checked" : ""}> Test and staff cards</label></div>
      </div>
      <div class="card"><h3>2 · Target definition</h3><p class="sub">Label from <code>fraud_confirmed_cases</code>: <code>case_status = 'CONFIRMED_FRAUD'</code></p>
        <label class="f">Performance window — fraud confirmed within</label>${seg("perf", [30, 60, 90], S.abt.perf, false)}
        <div class="note mt">Share of eventual fraud labels captured: 30 days <b>${cap(30)}</b> · 60 days <b>${cap(60)}</b> · 90 days <b>${cap(90)}</b>. Labels arrive late (chargebacks), so a short window under-counts fraud; a long one leaves less recent data to train on.</div>
        <div class="row mt"><div><label class="f">Out-of-time sample from</label><input class="inp" value="2026-09-01" readonly></div><div><label class="f">Data cut-off</label><input class="inp" value="2026-12-01" readonly></div></div>
      </div>
      <div class="card"><h3>3 · Join</h3>
        <div class="joinviz"><div class="box">Population<b>card_authorizations</b></div><div class="arr">LEFT JOIN<br>txn_id · as of txn_ts</div>
        <div class="box">Features<b>fs_txn_features</b><span class="note">${D.feature_store.columns.length - 9} variables${S.generated.length ? ` (${S.generated.length} new)` : ""}</span></div><div class="arr">LEFT JOIN<br>txn_id</div>
        <div class="box">Target<b>fraud_confirmed_cases</b></div></div>
      </div>
    </div>
    <div style="flex:1.15">
      <div class="card"><div class="row" style="align-items:center"><h3>Generated SQL</h3>
        <div style="flex:none"><button class="btn p" id="abt-run">▶ Run on Databricks</button></div></div>
        <pre class="code mt">${hl(abtSQL())}</pre></div>
      <div id="abt-out">${S.abt.built ? abtResult() : ""}</div>
    </div>
  </div>`;
  $$("[data-seg]", el).forEach(sg => $$("button", sg).forEach(b => b.onclick = () => {
    const k = sg.dataset.seg, v = k === "perf" ? +b.dataset.v : b.dataset.v;
    if (k === "perf") S.abt.perf = v;
    else { const arr = S.abt[k]; const i = arr.indexOf(v); if (i >= 0 && arr.length > 1) arr.splice(i, 1); else if (i < 0) arr.push(v); arr.sort(); if (k === "channels") arr.sort(); }
    S.abt.built = false; renderABT();
  }));
  $$("[data-ex]", el).forEach(c => c.onchange = () => { S.abt.excl[c.dataset.ex] = c.checked; renderABT(); });
  $("#abt-run").onclick = runABT;
}
async function runABT() {
  const out = $("#abt-out");
  const steps = ["Job riskbricks_build_abt submitted · serverless compute", "Reading fs_txn_features (Delta, " + fmt(D.feature_store.rows) + " rows)",
    "Joining labels with a " + S.abt.perf + "-day performance window", "Applying exclusions and maturity filter", "Writing " + SCHEMA + "." + abtName() + " and logging the run to abt_runs"];
  out.innerHTML = `<div class="card"><div class="prog" id="ap"></div></div>`;
  for (const s of steps) { $("#ap").insertAdjacentHTML("beforeend", `<div class="ok">${s}</div>`); await sleep(450); }
  S.abt.built = true; addObj("ABT", abtName()); markDone("abt");
  out.innerHTML = abtResult(); bindABTResult();
}
function abtResult() {
  const o = abtOption(); if (!o) return "";
  const bm = o.by_month.filter(r => r.count > 0);
  const W = 460, H = 160, bw = (W - 40) / bm.length, maxC = Math.max(...bm.map(r => r.count)), rates = bm.map(r => r.sum / r.count), maxR = Math.max(...rates) * 1.2;
  return `<div class="card"><h3>✓ ${abtName()}</h3><p class="sub">Built in 38 s on serverless compute · Delta table in Unity Catalog</p>
    <div class="kpis"><div class="kpi"><b>${fmt(o.rows)}</b><small>authorizations</small></div><div class="kpi"><b>${fmt(o.events)}</b><small>fraud (target = 1)</small></div>
    <div class="kpi"><b>${pct(o.events / o.rows, 2)}</b><small>fraud rate</small></div><div class="kpi"><b>${pct(o.labels_captured, 0)}</b><small>labels captured</small></div>
    <div class="kpi"><b>${fmt(o.train_rows)}</b><small>train</small></div><div class="kpi"><b>${fmt(o.oot_rows)}</b><small>out-of-time</small></div></div>
    <div class="chartbox mt"><h4>Authorizations and fraud rate by month</h4>
    <svg viewBox="0 0 ${W} ${H}" width="100%">${bm.map((r, i) => { const h = r.count / maxC * (H - 50); const x = 30 + i * bw; const y2 = H - 26 - rates[i] / maxR * (H - 50);
      return `<rect x="${x + 8}" y="${H - 26 - h}" width="${bw - 16}" height="${h}" fill="${r.m >= "2026-09" ? "#c7d7f5" : "#dbe7fb"}"/><text x="${x + bw / 2}" y="${H - 12}" font-size="10" text-anchor="middle">${r.m}${r.m >= "2026-09" ? " (OOT)" : ""}</text><circle cx="${x + bw / 2}" cy="${y2}" r="4" fill="#d93025"/><text x="${x + bw / 2}" y="${y2 - 8}" font-size="10" text-anchor="middle" fill="#d93025">${pct(rates[i], 2)}</text>`; }).join("")}</svg></div>
    <div style="display:flex;justify-content:space-between;align-items:center;margin-top:10px"><span class="note">Fraud typologies in the target: ${Object.entries(D.abt.by_type).map(([k, v]) => `${k.replace(/_/g, " ")} ${fmt(v)}`).join(" · ")}</span>
    <button class="btn p" id="to-fe">Continue to Feature Engineering →</button></div></div>`;
}
function bindABTResult() { const b = $("#to-fe"); if (b) b.onclick = () => go("fe"); }

/* =========================================================
   4. FEATURE ENGINEERING (binning)
   ========================================================= */
function M() { return D.models[S.fe.model]; }
function fineOf(v) { return M().binning[v].fine; }
function defaultCuts(v) {
  const b = M().binning[v], f = b.fine;
  if (f.type === "categorical") {
    return b.optimal.filter(r => r.label !== "Missing").map(r => r.label.split(", ").map(s => s.trim()));
  }
  return (b.splits || []).map(s => { let best = 0, d = 1e18; f.edges.forEach((e, i) => { const dd = Math.abs(e - s); if (dd < d) { d = dd; best = i; } }); return best; })
    .filter((x, i, a) => a.indexOf(x) === i).sort((a, b) => a - b);
}
function getCuts(v) { const k = S.fe.model + ":" + v; if (!S.fe.cuts[k]) S.fe.cuts[k] = defaultCuts(v); return S.fe.cuts[k]; }
function setCuts(v, c) { S.fe.cuts[S.fe.model + ":" + v] = c; }
function groupsOf(v) {
  const f = fineOf(v), cuts = getCuts(v);
  let groups = [];
  if (f.type === "categorical") {
    groups = cuts.map(cats => { let n = 0, e = 0; cats.forEach(c => { const i = f.cats.indexOf(c); if (i >= 0) { n += f.n[i]; e += f.e[i]; } }); return { label: cats.join(", "), n, e, cats }; });
    const covered = new Set(cuts.flat()); const rest = f.cats.filter(c => !covered.has(c));
    if (rest.length) { let n = 0, e = 0; rest.forEach(c => { const i = f.cats.indexOf(c); n += f.n[i]; e += f.e[i]; }); groups.push({ label: rest.join(", "), n, e, cats: rest }); }
  } else {
    const bounds = [0, ...cuts.map(c => c + 1), f.n.length];
    for (let g = 0; g < bounds.length - 1; g++) {
      let n = 0, e = 0; for (let i = bounds[g]; i < bounds[g + 1]; i++) { n += f.n[i]; e += f.e[i]; }
      const lo = g === 0 ? null : f.edges[cuts[g - 1]], hi = g === bounds.length - 2 ? null : f.edges[cuts[g]];
      groups.push({ label: lo == null ? `< ${fmtE(hi)}` : hi == null ? `>= ${fmtE(lo)}` : `${fmtE(lo)} – ${fmtE(hi)}`, n, e, lo, hi, from: bounds[g], to: bounds[g + 1] });
    }
  }
  if (f.miss_n) groups.unshift({ label: "Missing", n: f.miss_n, e: f.miss_e, missing: true });
  const TE = groups.reduce((a, g) => a + g.e, 0), TN = groups.reduce((a, g) => a + g.n - g.e, 0);
  groups.forEach(g => { const ne = g.n - g.e; g.ne = ne; g.rate = g.n ? g.e / g.n : 0;
    g.woe = Math.log(((ne + .5) / TN) / ((g.e + .5) / TE)); g.iv = ((ne / TN) - (g.e / TE)) * g.woe; });
  return groups;
}
const fmtE = x => x == null ? "" : Math.abs(x) >= 100 ? fmt(x, 0) : Math.abs(x) >= 10 ? fmt(x, 1) : fmt(x, 2);
function statsOf(groups) {
  const iv = groups.reduce((a, g) => a + g.iv, 0);
  const s = [...groups].filter(g => g.n).sort((a, b) => b.rate - a.rate);
  const TE = s.reduce((a, g) => a + g.e, 0), TN = s.reduce((a, g) => a + g.ne, 0);
  let auc = 0, cumNE = 0; s.forEach(g => { auc += (g.e / TE) * (cumNE / TN + (g.ne / TN) / 2); cumNE += g.ne; });
  let ks = 0, ce = 0, cn = 0; s.forEach(g => { ce += g.e / TE; cn += g.ne / TN; ks = Math.max(ks, ce - cn); });
  const reg = groups.filter(g => !g.missing).map(g => g.woe);
  const mono = reg.every((w, i) => i === 0 || w <= reg[i - 1]) || reg.every((w, i) => i === 0 || w >= reg[i - 1]);
  return { iv, gini: Math.abs(2 * (1 - auc) - 1), ks, bins: groups.filter(g => !g.missing).length, mono };
}
function renderFE() {
  const el = $("#tab-fe"); const m = M();
  if (!S.fe.varName || !m.binning[S.fe.varName]) S.fe.varName = m.selected.find(isNL) || m.selected[0];
  if (!S.fe.sel[S.fe.model].size) m.selected.forEach(v => S.fe.sel[S.fe.model].add(v));
  el.innerHTML = `
  <div class="toolbar">
    <div class="grp"><label class="f">Model</label><select class="inp" id="fe-model" style="width:230px">${Object.entries(D.models).map(([k, v]) => `<option value="${k}" ${k === S.fe.model ? "selected" : ""}>${v.name}</option>`).join("")}</select></div>
    <div class="grp"><label class="f">Variable</label><select class="inp" id="fe-var" style="width:230px">${m.screening.map(r => `<option ${r.name === S.fe.varName ? "selected" : ""}>${r.name}</option>`).join("")}</select></div>
    <div class="grp"><label class="f">Optimize by</label><select class="inp"><option>Information Value</option><option>Gini</option></select></div>
    <div class="grp"><label class="f">Monotonicity</label><select class="inp"><option>Auto (asc / desc)</option><option>None</option><option>Ascending</option><option>Descending</option></select></div>
    <div class="grp"><label class="f">Max bins <b id="mbv">${S.fe.maxBins}</b></label><input type="range" min="2" max="8" value="${S.fe.maxBins}" id="fe-mb"></div>
    <div class="grp"><label class="f">Missing values</label><select class="inp"><option>Separate group (default)</option><option>Worst-risk bin</option></select></div>
    <button class="btn p" id="fe-run">Run binning</button><button class="btn" id="fe-reset">Reset</button>
    <span class="note" style="margin-left:auto">engine: <b>optbinning</b> on Databricks · ABT <code>${S.abt.built ? abtName() : "abt_payment_fraud_mc_60d"}</code></span>
  </div>
  <div class="subtabs">${[["sel", "Variable Selection"], ["bin", "Binning"], ["logic", "Expose Logic"]].map(([k, l]) => `<button data-sub="${k}" class="${S.fe.sub === k ? "on" : ""}">${l}</button>`).join("")}</div>
  <div id="fe-body"></div>`;
  $("#fe-model").onchange = e => { S.fe.model = e.target.value; S.fe.varName = null; renderFE(); };
  $("#fe-var").onchange = e => { S.fe.varName = e.target.value; S.fe.sub = S.fe.sub === "sel" ? "bin" : S.fe.sub; renderFE(); };
  $("#fe-mb").oninput = e => { S.fe.maxBins = +e.target.value; $("#mbv").textContent = e.target.value; };
  $("#fe-run").onclick = () => { autoBin(S.fe.varName, S.fe.maxBins); S.fe.sub = "bin"; renderFE(); toast("Optimal binning re-run on Databricks (optbinning, CP solver)"); };
  $("#fe-reset").onclick = () => { setCuts(S.fe.varName, defaultCuts(S.fe.varName)); renderFE(); };
  $$("[data-sub]", el).forEach(b => b.onclick = () => { S.fe.sub = b.dataset.sub; renderFE(); });
  ({ sel: feSelection, bin: feBinning, logic: feLogic })[S.fe.sub]();
}
function autoBin(v, maxBins) {
  // greedy re-binning on the fine bins for a different max-bins setting (the real run uses optbinning)
  const f = fineOf(v); if (f.type === "categorical") return;
  let cuts = f.edges.map((_, i) => i);
  const evalIV = c => { setCuts(v, c); return statsOf(groupsOf(v)).iv; };
  while (cuts.length > maxBins - 1) {
    let best = null, bestIV = -1;
    for (let i = 0; i < cuts.length; i++) { const c = cuts.filter((_, j) => j !== i); const iv = evalIV(c); if (iv > bestIV) { bestIV = iv; best = c; } }
    cuts = best;
  }
  setCuts(v, cuts);
}
function feSelection() {
  const m = M(), sel = S.fe.sel[S.fe.model], b = $("#fe-body");
  const maxIV = Math.max(...m.screening.map(r => Math.min(r.iv, 2)));
  b.innerHTML = `<div class="card"><h3>Variable selection</h3>
    <p class="sub">${m.screening.length} candidate variables ranked on ${fmt(m.performance.n_train)} training authorizations (${fmt(m.performance.events_train)} fraud). ${m.screening.filter(r => r.iv >= .02).length} recommended (IV ≥ 0.02). Variables created in step 2 are tagged <span class="chip new">NEW</span>.</p>
    <div style="display:flex;gap:10px;align-items:flex-end;margin-bottom:10px">
      <div><label class="f">Top N</label><input class="inp" id="topn" value="8" style="width:70px"></div><button class="btn" id="sel-top">Select top N</button>
      <div><label class="f">Min IV</label><input class="inp" id="miniv" value="0.10" style="width:70px"></div><button class="btn" id="sel-min">Select IV ≥ min</button>
      <button class="btn o" id="sel-clear">Clear</button>
      <button class="btn p" id="fit-sel" style="margin-left:auto">Fit selected (${sel.size}) →</button></div>
    <table class="t"><thead><tr><th></th><th>#</th><th>Variable</th><th>Type</th><th>IV</th><th>Strength</th><th class="num">Gini</th><th class="num">Missing</th><th class="num">Unique</th><th>Flags</th></tr></thead>
    <tbody>${m.screening.map((r, i) => `<tr class="${sel.has(r.name) ? "sel" : ""}"><td><input type="checkbox" data-v="${r.name}" ${sel.has(r.name) ? "checked" : ""}></td><td>${i + 1}</td>
      <td><a href="#" data-open="${r.name}" style="color:var(--blue);text-decoration:none">${r.name}</a> ${isNL(r.name) ? '<span class="chip new">NEW</span>' : ""}</td>
      <td><span class="chip ${r.type === "N" ? "m" : "w"}">${r.type}</span></td>
      <td><span class="ivbar" style="width:${Math.max(2, Math.min(r.iv, 2) / maxIV * 90)}px"></span>${r.iv.toFixed(3)}</td><td>${strengthChip(r.strength)}</td>
      <td class="num">${r.gini.toFixed(3)}</td><td class="num">${pct(r.missing)}</td><td class="num">${fmt(r.unique)}</td>
      <td>${r.iv > 1.5 ? '<span class="flag">very strong — check for leakage</span>' : r.iv > .5 ? '<span class="flag">very strong</span>' : ""}${r.missing > .5 ? ' <span class="flag">mostly missing</span>' : ""}</td></tr>`).join("")}</tbody></table>
    <p class="note">IV: &lt;0.02 not predictive · 0.02–0.1 weak · 0.1–0.3 medium · 0.3–0.5 strong · ≥0.5 very strong. Fraud is rare, so strong signals produce high IVs; very high values are flagged for a leakage review before they enter a model.</p></div>`;
  $$("[data-v]", b).forEach(c => c.onchange = () => { c.checked ? sel.add(c.dataset.v) : sel.delete(c.dataset.v); feSelection(); });
  $$("[data-open]", b).forEach(a => a.onclick = e => { e.preventDefault(); S.fe.varName = a.dataset.open; S.fe.sub = "bin"; renderFE(); });
  $("#sel-top").onclick = () => { sel.clear(); m.screening.slice(0, +$("#topn").value).forEach(r => sel.add(r.name)); feSelection(); };
  $("#sel-min").onclick = () => { sel.clear(); m.screening.filter(r => r.iv >= +$("#miniv").value).forEach(r => sel.add(r.name)); feSelection(); };
  $("#sel-clear").onclick = () => { sel.clear(); feSelection(); };
  $("#fit-sel").onclick = async () => { const btn = $("#fit-sel"); btn.innerHTML = `<span class="spin"></span>Fitting ${sel.size} variables…`; await sleep(900); S.fe.fitted = true; markDone("fe"); S.fe.sub = "bin"; S.fe.varName = [...sel].find(isNL) || [...sel][0]; renderFE(); toast(`${sel.size} variables binned with optbinning on Databricks`); };
}
function feBinning() {
  const v = S.fe.varName, f = fineOf(v), groups = groupsOf(v), st = statsOf(groups), b = $("#fe-body");
  const COLORS = ["#a7c4ec", "#8fcf9f", "#f4c49b", "#c9b3e6", "#f2a6a6", "#9fd6d2", "#e6d28f", "#c7cbd3"];
  const missG = groups.find(g => g.missing);
  b.innerHTML = `<div class="card">
    <div class="kpis" style="align-items:center"><div class="kpi"><b>${st.iv.toFixed(3)}</b><small>IV</small></div><div class="kpi"><b>${pct(st.gini)}</b><small>Gini</small></div>
    <div class="kpi"><b>${pct(st.ks)}</b><small>KS</small></div><div class="kpi"><b>${st.bins}</b><small>Bins</small></div>
    <div class="kpi ${st.mono ? "good" : "bad"}"><b>${st.mono ? "✓ Yes" : "✕ No"}</b><small>Monotonic</small></div>${strengthChip(strengthOf(st.iv))}
    ${isNL(v) ? '<span class="chip new">Created in step 2</span>' : ""}</div>
    <div class="note mt" style="border:1px dashed var(--line);padding:6px 10px;border-radius:6px"><b>Missing values:</b> ${missG ? `${fmt(missG.n)} authorizations (${pct(missG.n / groups.reduce((a, g) => a + g.n, 0))}) kept as their own group, WOE ${missG.woe.toFixed(3)}.` : "No missing values in training; missing values in production are scored with WOE 0 (neutral). Choose 'worst-risk bin' for a conservative treatment."}</div>
  </div>
  <div class="grid2">
    <div class="chartbox"><h4>Count by bin ${f.type === "numerical" ? '<span style="color:#d93025">● drag red lines · click a bar to add a cut · double-click a line to remove</span>' : "· categorical: merge groups in the table"}</h4><div id="cnt-chart"></div></div>
    <div class="chartbox"><h4>WOE by group</h4><div id="woe-chart"></div></div>
  </div>
  <div class="card mt"><div class="row" style="align-items:center"><h3>Bin statistics</h3><div style="flex:none;display:flex;gap:8px">
    <button class="btn sm" id="merge">Merge selected</button><button class="btn sm" id="save-bin">Save binning</button></div></div>
    <table class="t mt"><thead><tr><th></th><th>Label</th><th class="num">Group</th><th class="num">Count</th><th class="num">Fraud</th><th class="num">Non-fraud</th><th class="num">Fraud rate</th><th class="num">WOE</th><th class="num">IV contrib</th><th>Trend</th></tr></thead>
    <tbody>${groups.map((g, i) => { const prev = groups[i - 1]; const tr = !prev || prev.missing || g.missing ? "" : g.woe > prev.woe ? '<span style="color:var(--green)">↑</span>' : '<span style="color:var(--red)">↓</span>';
      return `<tr><td>${g.missing ? "" : `<input type="checkbox" data-g="${i}">`}</td><td>${g.missing ? "<i>Missing</i> <span class='flag'>own group</span>" : esc(g.label)}</td><td class="num">${g.missing ? 0 : i + (missG ? 0 : 1)}</td>
      <td class="num">${fmt(g.n)}</td><td class="num">${fmt(g.e)}</td><td class="num">${fmt(g.ne)}</td><td class="num">${pct(g.rate, 2)}</td>
      <td class="num" style="color:${g.woe >= 0 ? "var(--green)" : "var(--red)"};font-weight:600">${g.woe.toFixed(4)}</td><td class="num">${g.iv.toFixed(4)}</td><td>${tr}</td></tr>`; }).join("")}</tbody></table>
    <p class="note">WOE = ln(%non-fraud / %fraud): negative (red) bins are riskier. Every manual change is recorded with your name for the model documentation.</p></div>`;
  drawCountChart(v, groups, COLORS); drawWoeChart(groups, COLORS);
  $("#merge").onclick = () => {
    const idx = $$("[data-g]:checked", b).map(c => +c.dataset.g);
    if (idx.length < 2) return toast("Select two or more adjacent groups to merge");
    const gs = groupsOf(v);
    if (f.type === "categorical") { const cats = idx.flatMap(i => gs[i].cats); const keep = gs.filter((g, i) => !g.missing && !idx.includes(i)).map(g => g.cats); setCuts(v, [...keep, cats]); }
    else { const reg = gs.filter(g => !g.missing); const offs = missG ? 1 : 0; const ids = idx.map(i => i - offs).sort((a, b) => a - b);
      const cuts = getCuts(v).filter((c, k) => !(k >= ids[0] && k < ids[ids.length - 1])); setCuts(v, cuts); }
    feBinning(); toast("Groups merged · WOE and IV recalculated");
  };
  $("#save-bin").onclick = () => { addObj("BIN", `binning/${S.fe.model}/${v}.json`); toast(`Binning for ${v} saved to Unity Catalog volume · shared with the team`); };
}
function drawCountChart(v, groups, COLORS) {
  const f = fineOf(v), W = 560, H = 230, padL = 36, padB = 30, host = $("#cnt-chart");
  if (f.type === "categorical") {
    const gs = groups.filter(g => !g.missing), maxN = Math.max(...gs.map(g => g.n)), bw = (W - padL - 10) / gs.length;
    host.innerHTML = `<svg viewBox="0 0 ${W} ${H}" width="100%">${gs.map((g, i) => { const h = g.n / maxN * (H - padB - 20), eh = g.e / maxN * (H - padB - 20) * 40;
      return `<rect x="${padL + i * bw + 6}" y="${H - padB - h}" width="${bw - 12}" height="${h}" fill="${COLORS[i % 8]}" opacity=".6"/><rect x="${padL + i * bw + 6}" y="${H - padB - Math.min(eh, h)}" width="${bw - 12}" height="${Math.min(eh, h)}" fill="${COLORS[i % 8]}"/><text x="${padL + i * bw + bw / 2}" y="${H - 14}" font-size="9.5" text-anchor="middle">${esc(g.label.length > 18 ? g.label.slice(0, 17) + "…" : g.label)}</text>`; }).join("")}</svg>`;
    return;
  }
  const n = f.n.length, bw = (W - padL - 10) / n, maxN = Math.max(...f.n), cuts = getCuts(v);
  const gi = i => { let g = 0; cuts.forEach(c => { if (i > c) g++; }); return g; };
  const scale = x => Math.sqrt(x / maxN) * (H - padB - 20);
  host.innerHTML = `<svg viewBox="0 0 ${W} ${H}" width="100%" id="cc">
    ${[0, .25, .5, .75, 1].map(t => `<line x1="${padL}" x2="${W - 10}" y1="${H - padB - t * (H - padB - 20)}" y2="${H - padB - t * (H - padB - 20)}" stroke="#eef0f3"/>`).join("")}
    ${f.n.map((c, i) => { const h = scale(c), eh = Math.min(h, scale(f.e[i]) * 3); const col = COLORS[gi(i) % 8];
      return `<rect class="fb" data-i="${i}" x="${padL + i * bw + 1}" y="${H - padB - h}" width="${bw - 2}" height="${Math.max(h, 1)}" fill="${col}" opacity=".55"><title>${i === 0 ? "< " + fmtE(f.edges[0]) : i === n - 1 ? ">= " + fmtE(f.edges[n - 2]) : fmtE(f.edges[i - 1]) + " – " + fmtE(f.edges[i])}: ${fmt(c)} auths, ${fmt(f.e[i])} fraud</title></rect>
      <rect x="${padL + i * bw + 1}" y="${H - padB - eh}" width="${bw - 2}" height="${eh}" fill="${col}" pointer-events="none"/>`; }).join("")}
    ${groups.filter(g => !g.missing).map((g, k) => `<text x="${padL + ((g.from + g.to) / 2) * bw}" y="${H - 12}" font-size="10" text-anchor="middle" fill="#4b5563">G${k + 1}</text>`).join("")}
    ${cuts.map((c, k) => { const x = padL + (c + 1) * bw; return `<g class="cut" data-k="${k}"><line x1="${x}" x2="${x}" y1="14" y2="${H - padB}" stroke="#d93025" stroke-width="2"/><rect x="${x - 6}" y="14" width="12" height="${H - padB - 14}" fill="transparent"/><circle cx="${x}" cy="${H - padB}" r="4" fill="#d93025"/><circle cx="${x}" cy="14" r="3" fill="#d93025"/><text x="${x}" y="10" font-size="9" text-anchor="middle" fill="#d93025">${fmtE(f.edges[c])}</text></g>`; }).join("")}
    <text x="${padL}" y="${H - 2}" font-size="9" fill="#8a94a6">light: all authorizations (sqrt scale) · dark: fraud (×3)</text>
  </svg>`;
  const svg = $("#cc");
  const toIdx = evt => { const pt = svg.createSVGPoint(); pt.x = evt.clientX; pt.y = evt.clientY; const p = pt.matrixTransform(svg.getScreenCTM().inverse()); return Math.round((p.x - padL) / bw) - 1; };
  $$(".cut", svg).forEach(g => {
    g.onmousedown = e => {
      e.preventDefault(); const k = +g.dataset.k;
      const move = ev => { let i = toIdx(ev); const c = [...getCuts(v)]; const lo = k ? c[k - 1] + 1 : 0, hi = k < c.length - 1 ? c[k + 1] - 1 : n - 2; i = Math.max(lo, Math.min(hi, i)); if (i !== c[k]) { c[k] = i; setCuts(v, c); feBinning(); } };
      const up = () => { document.removeEventListener("mousemove", move); document.removeEventListener("mouseup", up); };
      document.addEventListener("mousemove", move); document.addEventListener("mouseup", up);
    };
    g.ondblclick = () => { const c = getCuts(v).filter((_, j) => j !== +g.dataset.k); setCuts(v, c); feBinning(); };
  });
  $$(".fb", svg).forEach(r => r.onclick = () => { const i = +r.dataset.i; if (i >= n - 1) return; const c = getCuts(v); if (c.includes(i)) return; setCuts(v, [...c, i].sort((a, b) => a - b)); feBinning(); });
}
function drawWoeChart(groups, COLORS) {
  const W = 560, H = 230, pad = 36, gs = groups, bw = (W - pad - 10) / gs.length;
  const mx = Math.max(1, ...gs.map(g => Math.abs(g.woe))) * 1.1, y0 = (H - 30) / 2 + 6, sc = (H - 50) / 2 / mx;
  $("#woe-chart").innerHTML = `<svg viewBox="0 0 ${W} ${H}" width="100%"><line x1="${pad}" x2="${W - 10}" y1="${y0}" y2="${y0}" stroke="#9aa6b8"/>
    ${[mx, mx / 2, -mx / 2, -mx].map(t => `<text x="${pad - 6}" y="${y0 - t * sc + 3}" font-size="9" text-anchor="end" fill="#8a94a6">${t.toFixed(1)}</text>`).join("")}
    ${gs.map((g, i) => { const h = g.woe * sc; return `<rect x="${pad + i * bw + 8}" y="${h >= 0 ? y0 - h : y0}" width="${bw - 16}" height="${Math.abs(h)}" fill="${g.woe >= 0 ? "#8fcf9f" : "#f2a6a6"}" stroke="${g.woe >= 0 ? "#2e7d32" : "#d93025"}"/>
      <text x="${pad + i * bw + bw / 2}" y="${H - 6}" font-size="10" text-anchor="middle">${g.missing ? "Miss" : "G" + (i + (gs[0].missing ? 0 : 1))}</text><text x="${pad + i * bw + bw / 2}" y="${h >= 0 ? y0 - h - 4 : y0 - h + 12}" font-size="9.5" text-anchor="middle" fill="#4b5563">${g.woe.toFixed(2)}</text>`; }).join("")}</svg>`;
}
function binLogic(v) {
  const groups = groupsOf(v).filter(g => !g.missing), f = fineOf(v), miss = groupsOf(v).find(g => g.missing);
  let sql, py, fn;
  if (f.type === "categorical") {
    sql = `-- ${v} → grp_${v}, woe_${v}\nCASE\n${groups.map((g, i) => `  WHEN CAST(${v} AS STRING) IN (${g.cats.map(c => `'${c}'`).join(", ")}) THEN ${i + 1}`).join("\n")}\n  ELSE 0\nEND AS grp_${v},\nCASE\n${groups.map(g => `  WHEN CAST(${v} AS STRING) IN (${g.cats.map(c => `'${c}'`).join(", ")}) THEN ${g.woe.toFixed(4)}`).join("\n")}\n  ELSE 0.0\nEND AS woe_${v}`;
    py = `def score_${v}(value):\n    """${v} -> (group, woe)"""\n    groups = [\n${groups.map((g, i) => `        (${i + 1}, {${g.cats.map(c => `"${c}"`).join(", ")}}, ${g.woe.toFixed(4)}),`).join("\n")}\n    ]\n    for grp, cats, woe in groups:\n        if str(value) in cats:\n            return {"group": grp, "woe": woe}\n    return {"group": 0, "woe": 0.0}`;
    fn = `CREATE OR REPLACE FUNCTION ${SCHEMA}.woe_${v}(x STRING)\nRETURNS DOUBLE\nCOMMENT 'RiskBricks binning · model ${S.fe.model} · approved binning'\nRETURN ${sql.split("AS grp_")[1].split(",\n")[1].replace(/ AS woe_.*$/, "").replace(new RegExp(`CAST\\(${v} AS STRING\\)`, "g"), "x")};`;
  } else {
    const cond = g => g.lo == null ? `${v} < ${g.hi}` : g.hi == null ? `${v} >= ${g.lo}` : `${v} < ${g.hi}`;
    sql = `-- ${v} → grp_${v}, woe_${v} · IV=${statsOf(groupsOf(v)).iv.toFixed(4)}\nCASE\n  WHEN ${v} IS NULL THEN 0\n${groups.map((g, i) => `  WHEN ${cond(g)} THEN ${i + 1}`).join("\n").replace(/WHEN [^\n]* THEN (\d+)$/, "ELSE $1")}\nEND AS grp_${v},\nCASE\n  WHEN ${v} IS NULL THEN ${(miss ? miss.woe : 0).toFixed(4)}\n${groups.map(g => `  WHEN ${cond(g)} THEN ${g.woe.toFixed(4)}`).join("\n").replace(/WHEN [^\n]* THEN (-?[\d.]+)$/, "ELSE $1")}\nEND AS woe_${v}`;
    py = `def score_${v}(value):\n    """${v} -> (group, woe). IV=${statsOf(groupsOf(v)).iv.toFixed(4)}"""\n    import math\n    if value is None or (isinstance(value, float) and math.isnan(value)):\n        return {"group": 0, "woe": ${(miss ? miss.woe : 0).toFixed(4)}}\n    cuts = [${getCuts(v).map(c => f.edges[c]).join(", ")}]\n    woe = [${groups.map(g => g.woe.toFixed(4)).join(", ")}]\n    g = sum(value >= c for c in cuts)\n    return {"group": g + 1, "woe": woe[g]}`;
    fn = `CREATE OR REPLACE FUNCTION ${SCHEMA}.woe_${v}(x DOUBLE)\nRETURNS DOUBLE\nCOMMENT 'RiskBricks binning · model ${S.fe.model} · approved binning'\nRETURN ${sql.split("END AS grp_" + v + ",\n")[1].replace(/ AS woe_.*$/, "").replace(new RegExp(`\\b${v}\\b`, "g"), "x")};`;
  }
  return { sql, py, fn };
}
function feLogic() {
  const v = S.fe.varName, L = binLogic(v), b = $("#fe-body");
  b.innerHTML = `<div class="card"><h3>Expose the logic · <code>${v}</code></h3><p class="sub">The approved binning as code. The same definition feeds training, batch scoring, the real-time endpoint and the model documentation, so IT and validation read exactly what the model uses.</p>
    <div class="grid2"><div><b style="font-size:12px">SQL (Databricks SQL, Spark, any warehouse)</b><pre class="code mt">${hl(L.sql)}</pre></div>
    <div><b style="font-size:12px">Python scorer (zero dependencies)</b><pre class="code mt">${hl(L.py)}</pre></div></div>
    <div class="mt"><b style="font-size:12px">Unity Catalog function — governed, versioned, callable from SQL, notebooks and the decision API</b><pre class="code mt">${hl(L.fn)}</pre></div>
    <div style="display:flex;gap:8px;margin-top:12px"><button class="btn g" id="reg-fn">Register function in Unity Catalog</button><button class="btn" id="cp-sql">Copy SQL</button></div></div>`;
  $("#reg-fn").onclick = () => { addObj("FN", `woe_${v}`); toast(`${SCHEMA}.woe_${v} registered · lineage to fs_txn_features.${v}`); };
  $("#cp-sql").onclick = () => { navigator.clipboard?.writeText(L.sql); toast("SQL copied"); };
}

/* =========================================================
   5. SCORECARD
   ========================================================= */
function renderModel() {
  const el = $("#tab-model"), k = S.sc.model, m = D.models[k], P = m.performance;
  const reg = S.sc.registered[k];
  const byVar = {}; m.scorecard.points.forEach(p => (byVar[p.variable] = byVar[p.variable] || []).push(p));
  el.innerHTML = `
  <div class="row" style="align-items:center;margin-bottom:10px"><div><p class="h1">Scorecard</p><p class="lead mb0">Logistic regression on the binned variables, converted to points. Higher score = higher fraud risk. ${m.scorecard.base} points = odds ${m.scorecard.base_odds}; +${m.scorecard.pdo} points doubles the odds.</p></div>
    <div style="flex:none" class="seg">${Object.entries(D.models).map(([kk, v]) => `<button data-m="${kk}" class="${kk === k ? "on" : ""}">${v.name}</button>`).join("")}</div></div>
  <div class="kpis"><div class="kpi"><b>${pct(P.train.gini)}</b><small>Gini · train</small></div><div class="kpi good"><b>${pct(P.oot.gini)}</b><small>Gini · out-of-time</small></div>
    <div class="kpi"><b>${pct(P.oot.ks)}</b><small>KS · OOT</small></div><div class="kpi"><b>${fmt(P.events_train)}</b><small>fraud · train</small></div><div class="kpi"><b>${fmt(P.events_oot)}</b><small>fraud · OOT</small></div>
    <div class="kpi"><b>${m.selected.length}</b><small>variables</small></div></div>
  <div class="row mt" style="align-items:flex-start">
    <div class="card" style="flex:1.2"><h3>Points table</h3><p class="sub">PDO ${m.scorecard.pdo} · base ${m.scorecard.base}. Each authorization's score is the sum of its bins' points.</p>
      <table class="t"><thead><tr><th>Variable</th><th>Bin</th><th class="num">WOE</th><th class="num">Points</th></tr></thead><tbody>
      ${Object.entries(byVar).map(([v, rows]) => rows.map((r, i) => `<tr>${i === 0 ? `<td rowspan="${rows.length}" style="vertical-align:top"><code>${v}</code>${isNL(v) ? ' <span class="chip new">NEW</span>' : ""}</td>` : ""}<td>${esc(r.bin)}</td><td class="num">${r.woe.toFixed(3)}</td><td class="num"><b>${r.points}</b></td></tr>`).join("")).join("")}
      </tbody></table></div>
    <div style="flex:1">
      <div class="chartbox"><h4>Out-of-time score distribution — all vs confirmed fraud (share of each)</h4>${scoreHist(m)}</div>
      <div class="card mt"><h3>Promote</h3>
        ${reg ? `<p class="sub">✓ Registered <code>${SCHEMA}.fraud_scorecard_${k.toLowerCase()}</code> version ${reg.v} · alias <b>@champion</b></p>
          <div class="note">MLflow run, ABT version (Delta time travel), binning JSON and the points table are linked in lineage.</div>`
        : `<p class="sub">Register this scorecard as a versioned model in Unity Catalog.</p>`}
        <div style="display:flex;gap:8px;margin-top:8px"><button class="btn g" id="sc-reg" ${reg ? "disabled" : ""}>${reg ? "✓ Registered" : "Register in Unity Catalog"}</button><button class="btn" id="sc-doc">Generate model documentation</button><button class="btn" id="sc-csv">Download CSV</button></div>
      </div>
      <div class="card"><h3>Model documentation (auto-generated)</h3><ul style="margin:0;padding-left:18px;font-size:12.5px;color:var(--ink2)">
        <li>Population, target and performance window from <code>abt_runs</code></li><li>Variable definitions and plain-English prompts from <code>variable_registry</code></li>
        <li>Binning decisions, including manual overrides and who made them</li><li>Train vs out-of-time performance, stability and score distribution</li><li>Lineage from Kafka topic / Oracle table to every model input</li></ul></div>
    </div>
  </div>`;
  $$("[data-m]", el).forEach(b => b.onclick = () => { S.sc.model = b.dataset.m; renderModel(); });
  $("#sc-reg").onclick = async () => { const btn = $("#sc-reg"); btn.innerHTML = '<span class="spin"></span>Logging to MLflow…'; await sleep(900); S.sc.registered[k] = { v: k === "A" ? 4 : 2 }; addObj("MODEL", `fraud_scorecard_${k.toLowerCase()}@champion`); if (Object.keys(S.sc.registered).length) markDone("model"); renderModel(); toast("Registered in Unity Catalog with alias @champion"); };
  $("#sc-doc").onclick = () => toast("Model documentation draft written to the project volume (SR 11-7 template)");
  $("#sc-csv").onclick = () => { const csv = "variable,bin,woe,points\n" + m.scorecard.points.map(p => `${p.variable},"${p.bin}",${p.woe},${p.points}`).join("\n"); const a = document.createElement("a"); a.href = URL.createObjectURL(new Blob([csv], { type: "text/csv" })); a.download = `scorecard_${k}.csv`; a.click(); };
}
function scoreHist(m) {
  const e = m.hist.edges, A = m.hist.all, F = m.hist.fraud, sa = A.reduce((a, b) => a + b, 0), sf = F.reduce((a, b) => a + b, 0) || 1;
  const W = 460, H = 190, pad = 30, bw = (W - pad - 10) / A.length, mx = Math.max(...A.map(x => x / sa), ...F.map(x => x / sf));
  return `<svg viewBox="0 0 ${W} ${H}" width="100%">${A.map((a, i) => { const ha = a / sa / mx * (H - 40), hf = F[i] / sf / mx * (H - 40); const x = pad + i * bw;
    return `<rect x="${x + 1}" y="${H - 24 - ha}" width="${bw / 2 - 1}" height="${ha}" fill="#a7c4ec"/><rect x="${x + bw / 2}" y="${H - 24 - hf}" width="${bw / 2 - 1}" height="${hf}" fill="#f2a6a6"/>${i % 3 === 0 ? `<text x="${x}" y="${H - 10}" font-size="9" fill="#6b7280">${e[i]}</text>` : ""}`; }).join("")}
    <rect x="${W - 150}" y="6" width="10" height="10" fill="#a7c4ec"/><text x="${W - 136}" y="15" font-size="10">all authorizations</text><rect x="${W - 150}" y="22" width="10" height="10" fill="#f2a6a6"/><text x="${W - 136}" y="31" font-size="10">confirmed fraud</text></svg>`;
}

/* =========================================================
   6. STRATEGY & DEPLOY
   ========================================================= */
const OUTCOMES = { DECLINE: "dec", "STEP-UP": "rev", APPROVE: "app" };
function defaults(k) {
  const t = D.models[k].strategy;
  const dec = (t.find(r => r.false_pos_ratio <= 1 && r.detection > 0) || t[t.length - 1]).cutoff;
  const rev = Math.max(380, dec - 60);
  return { dec, rev };
}
function cutRow(k, c) { return D.models[k].strategy.find(r => r.cutoff === c) || D.models[k].strategy[0]; }
function decide(k, score) { const c = S.dep.cut[k]; return score >= c.dec ? "DECLINE" : score >= c.rev ? "STEP-UP" : "APPROVE"; }
function scoreRecord(k, rec) {
  const spec = D.models[k].spec, parts = {};
  for (const [v, s] of Object.entries(spec)) {
    const x = rec[v]; let p;
    if (x == null || x === "" || Number.isNaN(x)) p = s.missing_points;
    else if (s.type === "categorical") { const i = s.cats.findIndex(c => c.includes(String(x))); p = i >= 0 ? s.points[i] : s.missing_points; }
    else { let i = 0; while (i < s.splits.length && +x >= s.splits[i]) i++; p = s.points[i]; }
    parts[v] = p;
  }
  return { score: Object.values(parts).reduce((a, b) => a + b, 0), parts };
}
function renderDeploy() {
  ["A", "B"].forEach(k => { if (!S.dep.cut[k]) S.dep.cut[k] = defaults(k); });
  const el = $("#tab-deploy");
  el.innerHTML = `<p class="h1">Strategy, production mapping and deployment</p>
  <p class="lead">Combine the models into one decision, check what changes in production, and publish it as an API the authorization engine calls.</p>
  <div class="subtabs">${[["strategy", "Decision strategy"], ["prod", "Dev → Prod & impact"], ["api", "Deploy & test API"]].map(([k, l]) => `<button data-sub="${k}" class="${S.dep.sub === k ? "on" : ""}">${l}</button>`).join("")}</div>
  <div id="dep-body"></div>`;
  $$("[data-sub]", el).forEach(b => b.onclick = () => { S.dep.sub = b.dataset.sub; renderDeploy(); });
  ({ strategy: depStrategy, prod: depProd, api: depAPI })[S.dep.sub]();
}
function depStrategy() {
  const b = $("#dep-body");
  const branch = (k, cond) => { const m = D.models[k], c = S.dep.cut[k], d = cutRow(k, c.dec), r = cutRow(k, c.rev);
    return `<div class="node" style="flex:1"><div class="cond">${cond}</div><h5 style="margin-top:6px">${m.name}</h5><div class="note">Gini OOT ${pct(m.performance.oot.gini)} · <code>fraud_scorecard_${k.toLowerCase()}@champion</code></div>
      <label class="f mt">Decline if score ≥ <b>${c.dec}</b></label><input type="range" class="slider" min="380" max="800" step="20" value="${c.dec}" data-c="${k}:dec">
      <label class="f">Step-up (3DS / OTP) if score ≥ <b>${c.rev}</b></label><input type="range" class="slider" min="380" max="800" step="20" value="${c.rev}" data-c="${k}:rev">
      <div class="outcome dec"><span>DECLINE · score ≥ ${c.dec}</span><span>${pct(d.alert_rate, 2)} of auths · catches ${pct(d.detection, 0)}</span></div>
      <div class="outcome rev"><span>STEP-UP · ${c.rev}–${c.dec - 1}</span><span>${pct(r.alert_rate - d.alert_rate, 2)} of auths · +${pct(r.detection - d.detection, 0)}</span></div>
      <div class="outcome app"><span>APPROVE · &lt; ${c.rev}</span><span>${pct(1 - r.alert_rate, 2)} of auths</span></div>
      <div class="note mt">False positives per caught fraud at decline: <b>${d.false_pos_ratio}</b></div></div>`; };
  const tot = ["A", "B"].map(k => { const m = D.models[k], d = cutRow(k, S.dep.cut[k].dec), r = cutRow(k, S.dep.cut[k].rev); return { n: m.performance.n_oot, f: m.performance.events_oot, dA: d.alerts, dF: d.fraud_caught, rA: r.alerts, rF: r.fraud_caught, usd: r.fraud_usd_caught }; });
  const T = tot.reduce((a, x) => { Object.keys(x).forEach(k => a[k] = (a[k] || 0) + x[k]); return a; }, {});
  b.innerHTML = `<div class="card"><h3>Payment fraud strategy v3 <span class="chip m">draft</span></h3><p class="sub">Backtested on the out-of-time month (${fmt(T.n)} authorizations, ${fmt(T.f)} confirmed fraud). Move the sliders: the impact recalculates from the scored OOT data.</p>
    <div class="tree"><div class="node root" style="flex:.55;display:flex;flex-direction:column;justify-content:center"><h5>Authorization request</h5><div class="cond">POST /decision</div><div class="note mt">Online features from Lakebase · model features in the payload</div></div>
      <div class="vline"></div>${branch("A", "IF channel = 'CNP'")}${branch("B", "ELSE (channel = 'CP')")}</div></div>
  <div class="card"><h3>Backtest — strategy total (out-of-time)</h3>
    <div class="kpis"><div class="kpi good"><b>${pct(T.rF / T.f, 0)}</b><small>fraud stopped or challenged</small></div><div class="kpi"><b>${pct(T.dF / T.f, 0)}</b><small>declined outright</small></div>
    <div class="kpi"><b>${pct(T.rA / T.n, 2)}</b><small>auths challenged or declined</small></div><div class="kpi"><b>${((T.dA - T.dF) / Math.max(T.dF, 1)).toFixed(1)}</b><small>false declines per fraud</small></div>
    <div class="kpi"><b>$${fmt(T.usd)}</b><small>fraud $ intercepted (1 month, demo data)</small></div></div>
    <div style="display:flex;gap:8px;margin-top:12px"><button class="btn g" id="st-save">Save strategy v3</button><button class="btn" id="st-ab">Run as challenger (shadow mode)</button></div></div>`;
  $$("[data-c]", b).forEach(s => s.oninput = () => { const [k, w] = s.dataset.c.split(":"); S.dep.cut[k][w] = +s.value; if (S.dep.cut[k].rev > S.dep.cut[k].dec) S.dep.cut[k][w === "dec" ? "rev" : "dec"] = +s.value; depStrategy(); });
  $("#st-save").onclick = () => { addObj("STRAT", "payment_fraud_strategy_v3"); toast("Strategy v3 saved as a versioned config in Unity Catalog"); };
  $("#st-ab").onclick = () => toast("v3 will score live traffic in shadow mode next to v2 · no customer impact");
}
const MAPPING = [["txn_id", "AUTH_ID"], ["card_token", "CARD_TKN"], ["customer_id", "CUST_NO"], ["txn_ts", "AUTH_TS"], ["amount_usd", "TXN_AMT"], ["mcc", "MCC_CD"],
  ["merchant_id", "MERCH_ID"], ["merchant_state", "MERCH_ST"], ["channel", "POS_IND ('E' → CNP, 'P' → CP)"], ["device_id", "DEV_ID"], ["terminal_id", "TERM_ID"], ["auth_response", "RESP_CD"]];
function depProd() {
  const b = $("#dep-body"), v = S.dep.impactVar;
  const uses = k => D.models[k].selected.includes(v);
  const cands = [...new Set([...D.models.A.selected, ...D.models.B.selected, ...D.nl_variables.map(x => x.name)])];
  b.innerHTML = `<div class="row" style="align-items:flex-start">
  <div class="card" style="flex:1"><h3>Production mapping — no recoding</h3><p class="sub">Production authorizations land from Oracle with different names. Genie proposed this mapping from Unity Catalog metadata; a data steward approved it. The variables run unchanged on top of it.</p>
    <table class="t"><thead><tr><th>Logical (dev)</th><th>Production <code>prod_txn_auth</code></th><th>Status</th></tr></thead>
    <tbody>${MAPPING.map(([a, p]) => `<tr><td><code>${a}</code></td><td><code>${p}</code></td><td><span class="chip s">approved</span></td></tr>`).join("")}</tbody></table>
    <div class="genie mt"><div class="av">✓</div><div class="bubble" style="background:var(--green-l);border-color:#bfe3c8"><b>Validated:</b> features computed through the mapping match development on all ${fmt(D.sources.card_authorizations.rows)} authorizations — <b>0 rows differ</b> (notebook 05).</div></div>
  </div>
  <div class="card" style="flex:1"><h3>Impact analysis</h3><p class="sub">What depends on a variable before anyone changes it.</p>
    <label class="f">Variable</label><select class="inp" id="imp-var">${cands.map(c => `<option ${c === v ? "selected" : ""}>${c}</option>`).join("")}</select>
    <table class="t mt"><thead><tr><th>Consumer</th><th>Type</th><th>Impact</th></tr></thead><tbody>
      <tr><td><code>fraud_scorecard_a@champion</code></td><td>Model</td><td>${uses("A") ? `<span class="flag r">input · ${D.models.A.spec[v] ? `${Math.min(...D.models.A.spec[v].points)}–${Math.max(...D.models.A.spec[v].points)} pts` : ""}</span>` : '<span class="muted">not used</span>'}</td></tr>
      <tr><td><code>fraud_scorecard_b@champion</code></td><td>Model</td><td>${uses("B") ? `<span class="flag r">input · ${D.models.B.spec[v] ? `${Math.min(...D.models.B.spec[v].points)}–${Math.max(...D.models.B.spec[v].points)} pts` : ""}</span>` : '<span class="muted">not used</span>'}</td></tr>
      <tr><td><code>payment_fraud_strategy_v3</code></td><td>Strategy</td><td>${uses("A") || uses("B") ? '<span class="flag">via model score</span>' : '<span class="muted">not used</span>'}</td></tr>
      <tr><td><code>fs_card_realtime</code> (Lakebase)</td><td>Online feature</td><td><span class="flag">refreshed by stream</span></td></tr>
      <tr><td>Fraud ops dashboard · Genie space</td><td>BI</td><td><span class="muted">reads column</span></td></tr>
    </tbody></table>
    <p class="note">Lineage comes from Unity Catalog: Kafka topic / Oracle table → source table → feature → model → endpoint.</p></div>
  </div>`;
  $("#imp-var").onchange = e => { S.dep.impactVar = e.target.value; depProd(); };
}
function depAPI() {
  const b = $("#dep-body"); const samples = [...D.samples.A.map(s => ({ ...s, _m: "A" })), ...D.samples.B.map(s => ({ ...s, _m: "B" }))];
  const s = samples[S.dep.sample]; const payload = { ...s }; delete payload._m; delete payload.target_fraud; delete payload.target_fraud_type;
  b.innerHTML = `<div class="grid3">
    <div class="card mb0"><h3>Model Serving endpoint</h3><p class="sub mb0"><code>riskbricks-fraud-decision</code> · <span class="chip s">Ready</span><br>Strategy v3 + scorecards A and B · scale-to-zero off · p50 ≈ 35 ms</p></div>
    <div class="card mb0"><h3>Online features (Lakebase)</h3><p class="sub mb0"><code>fs_card_realtime</code> synced table · <span class="chip s">Synced</span><br>Velocity variables updated by the stream in seconds; the decision API looks them up by card_token</p></div>
    <div class="card mb0"><h3>Batch & precomputed</h3><p class="sub mb0"><code>riskbricks_daily_profiles</code> job · <span class="chip s">Scheduled 02:00</span><br>Profile variables precomputed for engines that call out (e.g. FICO / SAS) or read a table</p></div>
  </div>
  <div class="row mt" style="align-items:flex-start">
    <div class="card" style="flex:1"><h3>Test the decision API</h3>
      <label class="f">Sample authorization (out-of-time data)</label>
      <select class="inp" id="api-s">${samples.map((x, i) => `<option value="${i}" ${i === S.dep.sample ? "selected" : ""}>${x.channel} · ${x.txn_id} · ${x.target_fraud ? "confirmed fraud (" + x.target_fraud_type.replace(/_/g, " ") + ")" : "legitimate"}</option>`).join("")}</select>
      <label class="f mt">POST /serving-endpoints/riskbricks-fraud-decision/invocations</label>
      <textarea class="inp mono" id="api-body" rows="13" style="font-size:12px">${esc(JSON.stringify({ dataframe_records: [payload] }, null, 2))}</textarea>
      <div style="display:flex;gap:8px;margin-top:10px"><button class="btn p" id="api-send">Send →</button><button class="btn" id="api-curl">Copy as curl</button></div></div>
    <div class="card api-resp" style="flex:1"><h3>Response</h3><div id="api-out" class="muted">Send a request to see the decision.</div></div>
  </div>`;
  $("#api-s").onchange = e => { S.dep.sample = +e.target.value; depAPI(); };
  $("#api-curl").onclick = () => { navigator.clipboard?.writeText(`curl -X POST "$DATABRICKS_HOST/serving-endpoints/riskbricks-fraud-decision/invocations" -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d '${$("#api-body").value.replace(/\s+/g, " ")}'`); toast("curl copied"); };
  $("#api-send").onclick = async () => {
    let rec; try { rec = JSON.parse($("#api-body").value).dataframe_records[0]; } catch (e) { return toast("Invalid JSON"); }
    const out = $("#api-out"); out.innerHTML = '<span class="spin" style="border-color:#1f5fbf;border-right-color:transparent"></span> calling endpoint…'; await sleep(350);
    const k = rec.channel === "CP" ? "B" : "A", r = scoreRecord(k, rec), dec = decide(k, r.score);
    const top = Object.entries(r.parts).sort((a, b) => b[1] - a[1]).slice(0, 3);
    const lat = 24 + Math.round(Math.random() * 18);
    const resp = { decision: dec, model: `fraud_scorecard_${k.toLowerCase()}@champion`, strategy: "payment_fraud_strategy_v3", score: r.score,
      thresholds: S.dep.cut[k], reason_codes: top.map(([v, p]) => ({ variable: v, value: rec[v], points: p })), latency_ms: lat };
    out.innerHTML = `<div class="big-dec" style="color:${dec === "DECLINE" ? "var(--red)" : dec === "STEP-UP" ? "var(--amber)" : "var(--green)"}">${dec}</div>
      <div class="note">score <b>${r.score}</b> · ${D.models[k].name} · ${lat} ms</div><pre class="code mt">${hl(JSON.stringify(resp, null, 2))}</pre>`;
    markDone("deploy");
  };
}

const RENDER = { sources: renderSources, variables: renderVariables, abt: renderABT, fe: renderFE, model: renderModel, deploy: renderDeploy };

/* ---------------- boot ---------------- */
(async function boot() {
  D = window.DEMO_DATA || await (await fetch("data/demo.json")).json();
  renderShell(); renderSources();
  const h = location.hash.replace("#", ""); if (RENDER[h]) go(h);
})();
