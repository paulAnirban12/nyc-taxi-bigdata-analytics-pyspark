# Actual Spark Project Results (to be added after your run)

This folder intentionally starts without charts or numbers. Results must be **calculated by your group's actual run on official NYC TLC trip data**, not invented.

After `windows/01_RUN_LOCAL_REAL.bat` or `windows/04_RUN_CLUSTER.bat` succeeds, run:

```cmd
python scripts\publish_results.py --confirm-real
```

This copies a *small* selection of real result tables, charts and findings into this tracked folder so GitHub can display project evidence. Review and explain your results before pushing. **Raw Parquet files are never copied or committed.**

Record separately whether the results came from local mode or a real cluster and attach a truthful Spark application screenshot.
