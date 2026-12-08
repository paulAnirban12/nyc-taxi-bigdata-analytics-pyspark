# Simple 12-slide presentation outline

Slide 1 — Title, team, one-sentence project goal (30 sec)

Slide 2 — Problem and research question: when/where demand peaks; raw data quality (45 sec)

Slide 3 — Data source: official Yellow Taxi Parquet and zone lookup CSV; month choices (45 sec)

Slide 4 — Cluster architecture: master vs driver vs workers/executors; show screenshot (60 sec)

Slide 5 — Workflow: download → validate → clean → join → groupBy → charts (45 sec)

Slide 6 — Volume: dataset files, sizes and raw trip count (60 sec)

Slide 7 — Variety: show joining `PULocationID` to `LocationID` to get borough/zone (60 sec)

Slide 8 — Veracity: quality checks and number/percentage rejected (60 sec)

Slide 9 — Value: hourly demand chart and business interpretation (60 sec)

Slide 10 — Variability: weekday and monthly demand changes (60 sec)

Slide 11 — Optional Velocity: historical microbatch replay, explicitly **not live** (45 sec)

Slide 12 — Results, limitations and conclusion; GitHub repo and Q&A (60 sec)

**Suggested team division:** Person A: 1–3; Person B: 4–6; Person C: 7–9; Person D: 10–12. If only 3 presenters, redistribute 4 each.

**Visual priority:** One clear cluster screenshot, one validation summary table, three charts. No full-screen code wall. Use your actual numbers from the generated output.
