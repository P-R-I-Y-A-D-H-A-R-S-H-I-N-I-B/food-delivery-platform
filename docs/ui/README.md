# Demo app: UI reference screens

> **Status: design mockups.** The demo app is not built yet (it comes after the pipeline phases).
> All numbers on these screens are sample values, not live data.

The demo app lets a visitor send sample data from all 5 sources and watch it move through the platform.
Each visitor gets a private `demo_session_id`, and every screen shows only rows tagged with it.

| # | Screen | What it shows | Backed by |
|---|---|---|---|
| 1 | [Start](screens/01-start.png) | What the demo is, the architecture, and headline numbers | static |
| 2 | [Send data](screens/02-send-data.png) | One button per source, plus the "Inject bad data" and "Run batch now" switches | all ingestion paths |
| 3 | [Pipeline tracker](screens/03-pipeline-tracker.png) | Each record's time at every stage; streaming vs batch latency side by side | `fd_bronze.*`, `fd_silver.*`, `fd_gold.*`, `fd_ops.load_run_log` |
| 4 | [Data quality](screens/04-data-quality.png) | Rejections by error code, load runs, and an example rejected row | `fd_ops.rejected_records`, `fd_ops.load_run_log` |
| 5 | [My dashboard](screens/05-dashboard.png) | Gold KPIs for the session; delivery time by city, rain vs dry | `fd_gold.*` |

**Lite mode** (always on, cheap) versus **Full mode** (Dataflow and Cloud SQL CDC turned on for interviews and recordings): the chip in the top bar shows which one is running.

## Screens

![Start](screens/01-start.png)
![Send data](screens/02-send-data.png)
![Pipeline tracker](screens/03-pipeline-tracker.png)
![Data quality](screens/04-data-quality.png)
![My dashboard](screens/05-dashboard.png)

## Regenerating the images

The mockups are plain HTML in [`mockups/`](mockups/). After editing `build_mockups.py`:

```bash
python docs/ui/mockups/build_mockups.py
cd docs/ui && for f in mockups/*.html; do
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless=new --hide-scrollbars \
    --window-size=1440,900 --screenshot="$PWD/screens/$(basename "$f" .html).png" "file://$PWD/$f"
done
```
