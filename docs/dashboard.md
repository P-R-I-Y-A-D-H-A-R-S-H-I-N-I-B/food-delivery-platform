# Looker Studio dashboard (Phase 6)

Looker Studio reports can only be built in its web UI (no API / Terraform), so this is a click-through guide.
Every chart reads a **gold** table that Dataform rebuilds daily at 02:30 IST, so the dashboard never queries
bronze and stays cheap. ~15 minutes.

## 0. Before you start
- Sign in to <https://lookerstudio.google.com> with the **personal** Google account (the one that owns the GCP project).
- Tables used: `fd_gold.weather_daily_city`, `fd_gold.payments_daily`, `fd_gold.pipeline_health_daily`,
  `fd_gold.restaurant_menu_summary`, `fd_ops.dq_results`; later `fd_gold.orders_daily_city` and
  `fd_gold.order_payment_status` (after a Phase 5 CDC test + the `orders` tag).

## 1. Create the report and data sources
**Shortcut:** `source env.sh && python scripts/looker_link.py` prints a Data Studio (formerly Looker Studio)
link that creates the report in edit mode with `pipeline_health_daily` attached. Open it and click
**Edit and share → Acknowledge and save**. Then add the other four tables with step 2 below: `payments_daily`,
`weather_daily_city`, `restaurant_menu_summary` and `bq_cost_daily`. Without a template report the Linking
API can attach only one data source.

**Manual alternative:**
1. **Create → Report → BigQuery** → *My projects* → your project → dataset `fd_gold` → `weather_daily_city` → **Add**.
2. **Resource → Manage added data sources → Add a data source** → BigQuery → add each of the other tables above.
3. For each source: **Edit** → set *Data freshness* to **12 hours** (data changes once a day; a shorter cache
   only re-runs queries).

## 2. Page 1: "Platform health" (data source: `pipeline_health_daily`)
| Chart | Setup |
|---|---|
| Scorecards ×4 | Metrics: SUM `runs`, SUM `runs_failed`, SUM `rows_loaded`, SUM `rejected_records`. Date range dimension `day`. |
| Stacked column | Dimension `day`, breakdown `pipeline`, metric SUM `runs_failed` + SUM `runs_success`. |
| Table | Dimensions `pipeline`, `last_good_run_at`; metrics SUM `bytes_billed`, AVG `avg_run_seconds`. |
| Table (source `dq_results`) | Dimensions `checked_at`, `check_name`, `status`, `details`; filter `checked_at` last 7 days; conditional formatting: `status = FAIL` → red. |

## 3. Page 2: "Payments" (data source: `payments_daily`)
| Chart | Setup |
|---|---|
| Scorecards | SUM `net_inr`, SUM `collected_inr`, SUM `refunded_inr`, AVG `success_rate` (format: percent). |
| Bar | Dimension `method`, metric AVG `success_rate`, sorted ascending (the weakest method first). |
| Time series | Dimension `day`, metrics SUM `payments_succeeded`, SUM `payments_failed`. |
| Control | Drop-down list on `demo_session_id` (so a demo visitor can filter to their own session). |

## 4. Page 3: "Weather & menus" (data sources: `weather_daily_city`, `restaurant_menu_summary`)
| Chart | Setup |
|---|---|
| Time series | Dimension `day`, breakdown `city`, metric AVG `temp_avg_c`. |
| Heatmap table | Dimensions `city` × `day`, metric SUM `rainy_hours`, heatmap colour. |
| Table | From `restaurant_menu_summary`: `restaurant_name`, `city`, `items`, `items_available`, `veg_share`, `price_avg_inr`. |

## 5. Page 4 (after the `orders` tag is on): "Orders & rain"
| Chart | Setup |
|---|---|
| Combo chart | Source `orders_daily_city`: dimension `day`, bars SUM `orders`, line SUM `rainy_hours`. |
| Pie | Source `order_payment_status`: dimension `payment_status`, metric Record Count. |

## 5b. Page 5: "Cost" (data source: `bq_cost_daily`, Phase 7)
| Chart | Setup |
|---|---|
| Stacked bar | Dimension `day`, breakdown `component`, metric SUM `gib_billed`. |
| Scorecard | SUM `est_list_usd`, date range last 30 days. Label it "list price, before the 1 TiB/month free tier". |
| Table | Dimensions `component`, `detail`; metrics SUM `jobs`, SUM `gib_billed`; sort by `gib_billed` descending. |

Privacy: nothing on these pages reads PII. If you ever chart rider positions, `lat`/`lon` come back cut to
2 decimals (~1.1 km) for your account: that is the Phase 7 masking working, not a bug.

## 6. Share + screenshot
- **Share → Manage access → Anyone with the link can view.** Viewers see data through *your* credentials
  (owner's credentials is the default for BigQuery sources), so they need no GCP access; each page view may
  run small BigQuery queries billed to the project (cached for 12 h per step 1.3).
- Take a screenshot of each page into `docs/ui/screens/dashboard-*.png` and put the report link in the README.
