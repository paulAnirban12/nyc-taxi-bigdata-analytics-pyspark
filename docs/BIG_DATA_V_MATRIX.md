# Big Data V's — Evidence Matrix

Keep a screenshot or output file for each claimed V. A label on a slide is not enough.

| V | Method | Proof to submit | What to avoid claiming |
| --- | --- | --- | --- |
| Volume | Read January 2024 Parquet, then optionally Jan–Mar; count and sum file sizes | `outputs/real/quality_report.json`, Spark job screenshot | Don't claim record counts until you've run the analysis |
| Variety | Spark joins Yellow Taxi Parquet with Taxi Zone CSV via PULocationID | `borough_demand.csv`, the join section of `scripts/analyze.py` | File extensions alone are weak; show the join |
| Veracity | Apply explicit checks for timestamps, distances, positive amount, duration, selected months, zone ID | Quality JSON with accepted/rejected counts | Don't add overlapping issue counts to infer rejected total |
| Value | Group by hour, weekday, borough; aggregate trip counts and average total charges | Summary CSVs, four charts, your interpretation | Descriptive patterns are not forecasts |
| Variability | Inspect how counts vary by hour/day/month | Hourly/weekday/monthly summaries | With only one month you **cannot** claim month-to-month variability |
| Velocity (optional) | Spark Structured Streaming consumes three staged small CSV files in microbatches | `velocity_microbatches.csv`, screenshot of streaming output | This is a replay of historical/synthetic rows, not a live feed |

### Suggested explanation in the report

> We used Spark to compute quality and demand summaries from official NYC TLC trip records. The raw files are in Parquet, while the zone lookup is CSV. We calculated the number of rows before/after cleaning and interpreted grouped patterns. An optional Structured Streaming exercise replays historical test data; this demonstrates an API but not a live ingest system.

### Other V labels

Some courses teach Velocity, Volume, Variety, Veracity, Value and additional V's such as Variability, Visualization, Volatility, Viscosity, or Vulnerability. Their definitions differ. **Use your professor's exact list and don't force unsupported claims.**
