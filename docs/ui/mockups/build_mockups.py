import pathlib

OUT = pathlib.Path(__file__).resolve().parent
NAV = [("01-start","Start"),("02-send-data","Send data"),("03-pipeline-tracker","Pipeline tracker"),("04-data-quality","Data quality"),("05-dashboard","My dashboard")]
def page(slug, title, body, mode="lite"):
    nav = "".join(f'<a class="{"on" if s==slug else ""}" href="{s}.html">{n}</a>' for s,n in NAV)
    modechip = '<span class="chip lite">Lite mode · always on</span>' if mode=="lite" else '<span class="chip full">Full mode · Dataflow + CDC running</span>'
    return f'''<!DOCTYPE html><html><head><meta charset="utf-8"><title>{title}</title><link rel="stylesheet" href="style.css"></head><body>
<div class="top"><div class="logo">🍛 Food Delivery <span>Data Platform</span> · Live Demo</div><div class="spacer"></div>
{modechip}<span class="chip">session: <b class="mono">demo-7f3a9c</b></span><span class="chip">expires in 6d 23h</span></div>
<div class="layout"><div class="side">{nav}<div class="foot">You only see data tagged with your session id.<br>Demo data auto-deletes after 7 days.</div></div>
<div class="main">{body}</div></div><div class="note">UI mockup · sample numbers, not live data</div></body></html>'''

S = {}
S["01-start"] = ("Start", '''
<h1>See a real data platform move your data</h1>
<div class="sub">Send sample data from 5 different sources and watch it travel from raw (bronze) to clean (silver) to business tables (gold). Streaming vs batch, side by side.</div>
<div class="grid g2" style="margin-bottom:16px">
<div class="card"><h3>How it works</h3>
<ol style="margin-left:18px;line-height:1.9">
<li>You get a private <b>demo session</b> (<span class="mono">demo-7f3a9c</span>).</li>
<li>Click a source on <b>Send data</b> — orders, payments, rider GPS, menu files, weather.</li>
<li>Watch each record pass every stage on the <b>Pipeline tracker</b>.</li>
<li>Break things on purpose with <b>Inject bad data</b> and see the quality checks catch it.</li></ol>
<div style="margin-top:14px"><span class="btn">Start with sample data →</span> &nbsp;<span class="btn sec">Watch 3-min video</span></div></div>
<div class="card"><h3>Architecture</h3>
<div style="font-family:ui-monospace,Menlo,monospace;font-size:12px;line-height:1.75;background:#f7f8fb;border-radius:8px;padding:12px">
Menu files  → GCS → Eventarc → Cloud Run ─┐<br>
Weather API → Scheduler → Cloud Run job ──┤<br>
Payments    → Webhook (Cloud Run) → Pub/Sub ┤→ BigQuery bronze<br>
Rider GPS   → Pub/Sub → Dataflow ─────────┤   → silver → gold<br>
Orders DB   → Cloud SQL → Datastream (CDC) ┘   (Dataform)<br></div>
<div class="muted" style="margin-top:10px">Every load is logged in <span class="mono">fd_ops.load_run_log</span>; every rejected row in <span class="mono">fd_ops.rejected_records</span>.</div></div></div>
<div class="grid g4">
<div class="card kpi"><div class="muted">Sources</div><div class="v">5</div><div class="muted">file · API · webhook · CDC · stream</div></div>
<div class="card kpi"><div class="muted">Layers</div><div class="v">3 + ops</div><div class="muted">bronze → silver → gold</div></div>
<div class="card kpi"><div class="muted">Streaming latency</div><div class="v">~5 s</div><div class="muted">event → bronze</div></div>
<div class="card kpi"><div class="muted">Batch freshness</div><div class="v">≤ 60 min</div><div class="muted">or click “Run batch now”</div></div></div>
''')
S["02-send-data"] = ("Send data", '''
<h1>Send data</h1><div class="sub">Each button sends sample data through a different ingestion path. Limits: 20 actions per session, files ≤ 1 MB.</div>
<div class="grid g3">
<div class="card"><span class="tag t-stream">STREAMING</span><h3 style="margin-top:8px">🛵 Place orders</h3><div class="muted">Inserts orders into the app database (Cloud SQL). Datastream copies them to BigQuery (CDC).</div>
<div style="margin:12px 0"><span class="btn">Place 10 orders</span></div><div class="muted">Needs full mode</div></div>
<div class="card"><span class="tag t-stream">STREAMING</span><h3 style="margin-top:8px">💳 Payment webhooks</h3><div class="muted">Signed webhook → Cloud Run → Pub/Sub → bronze. Duplicate deliveries are dropped by event id.</div>
<div style="margin:12px 0"><span class="btn">Send 10 payments</span> <span class="btn sec">Resend same 3</span></div><div class="muted">Last: 10 sent · 0 duplicates loaded</div></div>
<div class="card"><span class="tag t-stream">STREAMING</span><h3 style="margin-top:8px">📍 Rider GPS</h3><div class="muted">GPS pings every 2 s → Pub/Sub → Dataflow (dedup, late data, windows) → bronze/silver.</div>
<div style="margin:12px 0"><span class="btn">Start 60 s simulation</span></div><div class="muted">Lite mode: Pub/Sub → BigQuery subscription</div></div>
<div class="card"><span class="tag t-batch">BATCH</span><h3 style="margin-top:8px">📄 Upload menu file</h3><div class="muted">CSV/JSON dropped into GCS → Eventarc → validated → bronze. Bad rows rejected with a reason.</div>
<div style="margin:12px 0;border:2px dashed #c7d2fe;border-radius:8px;padding:14px;text-align:center;color:#5b6478">Drop a file or <b style="color:#1d3dbf">choose sample</b><br><span class="muted">partner_a_menus.csv · partner_b (broken) · partner_c.json</span></div>
<div class="muted">Template: <span class="mono">restaurant_id,item_id,item_name,category,price_inr,…</span></div></div>
<div class="card"><span class="tag t-batch">BATCH</span><h3 style="margin-top:8px">🌦 Weather API</h3><div class="muted">Hourly Open-Meteo pull for 7 cities → raw JSON archived in GCS → bronze.</div>
<div style="margin:12px 0"><span class="btn">Fetch weather now</span></div><div class="muted">Next scheduled run: 14:00 IST</div></div>
<div class="card" style="border-color:#f5c2c0;background:#fffafa"><h3>🧪 Inject bad data</h3><div class="muted">Adds faults to whatever you send next: wrong types, unknown city, future timestamps, duplicates, missing columns.</div>
<div style="margin:14px 0;display:flex;align-items:center;gap:10px"><div style="width:44px;height:24px;border-radius:12px;background:#e76f51;position:relative"><div style="width:20px;height:20px;border-radius:50%;background:#fff;position:absolute;right:2px;top:2px"></div></div><b>ON</b> · 20% bad rows</div>
<div style="margin-top:6px"><span class="btn sec">▶ Run batch now (silver → gold)</span></div></div>
</div>''')
S["03-pipeline-tracker"] = ("Pipeline tracker", '''
<h1>Pipeline tracker</h1><div class="sub">Every record you sent, and the time it reached each stage. Streaming reaches bronze in seconds; batch waits for its run.</div>
<div class="grid g2" style="margin-bottom:16px">
<div class="card"><h3>Streaming vs batch — time to bronze</h3>
<div style="margin:6px 0 4px" class="muted">Payment webhook (median of 10)</div><div style="display:flex;align-items:center;gap:8px"><div style="height:22px;width:6%;background:#2a9d8f;border-radius:4px"></div><b style="white-space:nowrap">3.8 s</b></div>
<div style="margin:12px 0 4px" class="muted">Rider GPS via Pub/Sub (median of 30)</div><div style="display:flex;align-items:center;gap:8px"><div style="height:22px;width:8%;background:#2a9d8f;border-radius:4px"></div><b style="white-space:nowrap">5.1 s</b></div>
<div style="margin:12px 0 4px" class="muted">Menu file via GCS + Eventarc</div><div style="display:flex;align-items:center;gap:8px"><div style="height:22px;width:22%;background:#fca311;border-radius:4px"></div><b style="white-space:nowrap">41 s</b></div>
<div style="margin:12px 0 4px" class="muted">Gold tables (batch, hourly)</div><div style="display:flex;align-items:center;gap:8px"><div style="height:22px;width:88%;background:#e9c46a;border-radius:4px"></div><b style="white-space:nowrap">up to 60 min</b></div></div>
<div class="card"><h3>Stages</h3><div style="display:flex;align-items:center;gap:8px;margin:18px 0;font-weight:600;font-size:13px">
<span class="tag t-ok">Sent</span>→<span class="tag t-ok">Landing / Pub/Sub</span>→<span class="tag t-ok">Bronze</span>→<span class="tag t-wait">Silver</span>→<span class="tag t-wait">Gold</span></div>
<div class="muted" style="line-height:1.7">Green = record found at that stage (queried by your session id).<br>Grey = waiting for the next batch run. Red = rejected — see Data quality.</div></div></div>
<div class="card"><h3>Your records (latest 8)</h3><table>
<tr><th>Record</th><th>Source</th><th>Type</th><th>Sent</th><th>Landing / queue</th><th>Bronze</th><th>Silver</th><th>Gold</th></tr>
<tr><td class="mono">pay_000981</td><td>Payment webhook</td><td><span class="tag t-stream">stream</span></td><td>13:42:01</td><td>+0.2 s</td><td><span class="tag t-ok">+3.6 s</span></td><td><span class="tag t-wait">waiting</span></td><td><span class="tag t-wait">waiting</span></td></tr>
<tr><td class="mono">pay_000982</td><td>Payment webhook</td><td><span class="tag t-stream">stream</span></td><td>13:42:01</td><td>+0.2 s</td><td><span class="tag t-ok">+3.9 s</span></td><td><span class="tag t-wait">waiting</span></td><td><span class="tag t-wait">waiting</span></td></tr>
<tr><td class="mono">pay_000981 (resent)</td><td>Payment webhook</td><td><span class="tag t-stream">stream</span></td><td>13:42:05</td><td>+0.2 s</td><td><span class="tag t-bad">duplicate · dropped</span></td><td>—</td><td>—</td></tr>
<tr><td class="mono">gps R0042 ×30</td><td>Rider GPS</td><td><span class="tag t-stream">stream</span></td><td>13:41:20</td><td>+0.1 s</td><td><span class="tag t-ok">+5.1 s</span></td><td><span class="tag t-ok">+62 s (1-min window)</span></td><td><span class="tag t-wait">waiting</span></td></tr>
<tr><td class="mono">partner_a_menus.csv</td><td>Menu file</td><td><span class="tag t-batch">batch</span></td><td>13:40:12</td><td>+1 s</td><td><span class="tag t-ok">+41 s · 19 rows</span></td><td><span class="tag t-wait">waiting</span></td><td><span class="tag t-wait">waiting</span></td></tr>
<tr><td class="mono">partner_a (6 rows)</td><td>Menu file</td><td><span class="tag t-batch">batch</span></td><td>13:40:12</td><td>+1 s</td><td><span class="tag t-bad">rejected · 6</span></td><td>—</td><td>—</td></tr>
<tr><td class="mono">weather 7 cities</td><td>Weather API</td><td><span class="tag t-batch">batch</span></td><td>13:39:50</td><td>+2 s</td><td><span class="tag t-ok">+9 s · 7 rows</span></td><td><span class="tag t-wait">waiting</span></td><td><span class="tag t-wait">waiting</span></td></tr>
<tr><td class="mono">order O-10231</td><td>Orders DB (CDC)</td><td><span class="tag t-stream">stream</span></td><td>13:39:31</td><td>+0 s</td><td><span class="tag t-ok">+14 s</span></td><td><span class="tag t-wait">waiting</span></td><td><span class="tag t-wait">waiting</span></td></tr>
</table></div>''')
S["04-data-quality"] = ("Data quality", '''
<h1>Data quality</h1><div class="sub">What the checks caught in your session. Nothing is silently dropped: every rejected row is stored with its reason.</div>
<div class="grid g4" style="margin-bottom:16px">
<div class="card kpi"><div class="muted">Rows received</div><div class="v">106</div></div>
<div class="card kpi"><div class="muted">Loaded</div><div class="v" style="color:#1f7a35">94</div></div>
<div class="card kpi"><div class="muted">Rejected</div><div class="v" style="color:#b42318">12</div></div>
<div class="card kpi"><div class="muted">Duplicates skipped</div><div class="v">1 file · 3 events</div></div></div>
<div class="grid g2" style="margin-bottom:16px">
<div class="card"><h3>Rejections by reason</h3><table>
<tr><th>Error code</th><th>Meaning</th><th>Rows</th></tr>
<tr><td class="mono">BAD_TYPE</td><td>price “abc”, is_veg “maybe”</td><td>4</td></tr>
<tr><td class="mono">INVALID_ENUM</td><td>city “Gotham”, category “snack”</td><td>3</td></tr>
<tr><td class="mono">FUTURE_TIMESTAMP</td><td>updated_at next week</td><td>2</td></tr>
<tr><td class="mono">DUPLICATE_IN_FILE</td><td>same item twice in one file</td><td>2</td></tr>
<tr><td class="mono">SCHEMA_MISMATCH</td><td>file missing <span class="mono">price_inr</span> → quarantined</td><td>1 file</td></tr></table></div>
<div class="card"><h3>Load runs</h3><table>
<tr><th>Source</th><th>Status</th><th>Read</th><th>Loaded</th><th>Rejected</th></tr>
<tr><td>partner_a_menus.csv</td><td><span class="tag t-batch">PARTIAL</span></td><td>25</td><td>19</td><td>6</td></tr>
<tr><td>partner_a_menus_RESENT.csv</td><td><span class="tag t-wait">SKIPPED_DUPLICATE</span></td><td>0</td><td>0</td><td>0</td></tr>
<tr><td>partner_b_menus.csv</td><td><span class="tag t-bad">FAILED</span></td><td>—</td><td>0</td><td>file</td></tr>
<tr><td>partner_c_menus.json</td><td><span class="tag t-ok">SUCCESS</span></td><td>12</td><td>12</td><td>0</td></tr>
<tr><td>weather 13:00</td><td><span class="tag t-ok">SUCCESS</span></td><td>7</td><td>7</td><td>0</td></tr></table></div></div>
<div class="card"><h3>Rejected row example</h3><div class="mono" style="background:#f7f8fb;border-radius:8px;padding:12px;line-height:1.7">
error_code: <b>INVALID_ENUM</b> · field: city · value: "Gotham" · allowed: Chennai, Bengaluru, Mumbai, Delhi, Hyderabad, Pune, Kolkata<br>
source_ref: gs://fd-landing-…/incoming/menus/partner_a_menus.csv · row 14 · run_id 6b1e…c2</div></div>''')
S["05-dashboard"] = ("My dashboard", '''
<h1>My dashboard</h1><div class="sub">Gold tables for your session. Last batch run: 13:00 IST · <b style="color:#1d3dbf">Run batch now</b> to refresh.</div>
<div class="grid g4" style="margin-bottom:16px">
<div class="card kpi"><div class="muted">Orders</div><div class="v">40</div></div>
<div class="card kpi"><div class="muted">GMV</div><div class="v">₹18,420</div></div>
<div class="card kpi"><div class="muted">Avg delivery time</div><div class="v">31 min</div></div>
<div class="card kpi"><div class="muted">Payment success</div><div class="v">92%</div></div></div>
<div class="grid g2">
<div class="card"><h3>Avg delivery time by city — rain vs dry</h3>
<svg width="600" height="250" font-size="11" font-family="-apple-system,sans-serif">
<g transform="translate(40,10)">
<line x1="0" y1="200" x2="540" y2="200" stroke="#c9cfdb"/>
''' + "".join(f'<rect x="{i*76+8}" y="{200-d*4}" width="26" height="{d*4}" fill="#8da9c4"/><rect x="{i*76+36}" y="{200-r*4}" width="26" height="{r*4}" fill="#1d3dbf"/><text x="{i*76+35}" y="216" text-anchor="middle" fill="#5b6478">{c}</text>' for i,(c,d,r) in enumerate([("Chennai",28,39),("Bengaluru",33,44),("Mumbai",30,42),("Delhi",27,31),("Hyderabad",26,33),("Pune",25,30),("Kolkata",29,38)])) + '''
<rect x="380" y="-4" width="10" height="10" fill="#8da9c4"/><text x="394" y="5" fill="#5b6478">Dry</text><rect x="430" y="-4" width="10" height="10" fill="#1d3dbf"/><text x="444" y="5" fill="#5b6478">Rain</text>
</g></svg><div class="muted">Joins orders (CDC) + rider GPS (stream) + weather (API).</div></div>
<div class="card"><h3>Top restaurants</h3><table>
<tr><th>Restaurant</th><th>City</th><th>Orders</th><th>Revenue</th><th>Avg rating</th></tr>
<tr><td>R0012 · Spice Route Kitchen</td><td>Chennai</td><td>9</td><td>₹3,960</td><td>4.6</td></tr>
<tr><td>R0031 · Tiffin Junction</td><td>Bengaluru</td><td>7</td><td>₹2,870</td><td>4.4</td></tr>
<tr><td>R0047 · Harbour Bites</td><td>Mumbai</td><td>6</td><td>₹1,540</td><td>4.3</td></tr>
<tr><td>R0052 · Nawab's Pot</td><td>Hyderabad</td><td>6</td><td>₹3,320</td><td>4.7</td></tr>
<tr><td>R0066 · Old Lane Chaat</td><td>Delhi</td><td>5</td><td>₹1,210</td><td>4.1</td></tr></table>
<div class="muted" style="margin-top:12px">Full BI view in Looker Studio → (refreshes on its own schedule)</div></div></div>''', "full")

for slug,(title,body,*m) in S.items():
    (OUT/f"{slug}.html").write_text(page(slug,title,body,*(m or ["lite"])), encoding="utf-8")
print("written", len(S))
