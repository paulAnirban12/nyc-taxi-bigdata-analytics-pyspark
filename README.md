# NYC Yellow Taxi: Big Data V's with Apache Spark

**Course group project · Python 3.10 · Apache Spark 3.5.3 · Windows master–worker cluster**

> **Research question:** When and where are New York City yellow taxis most in demand, and how clean is the underlying trip data?

A small, reproducible **end-to-end PySpark project**: download official open data, validate records, join Parquet and CSV datasets, compute hourly / weekday / zone trends, visualize results, and demonstrate that workers in a standalone Spark cluster execute distributed tasks.

The project is designed to **succeed locally first** and then run unchanged with the group's Spark master and worker computers. The code is real, not a slide mockup. **Do not claim measured findings until you run it on the actual TLC files.**

## Project architecture

```text
Official NYC TLC data (Parquet trip files + CSV taxi-zone lookup)
                            |
                            v
                 Spark DataFrame ingestion
                            |
                            v
            Validation & data-quality metrics
                            |
                            v
            Clean trip data + lookup-table join
                            |
                            v
      Spark groupBy / avg / count / sum aggregations
                            |
                            v
       Small results collected to the driver computer
                            |
                            v
     CSV summaries + JSON evidence + charts + FINDINGS.md
```

**In cluster mode**, the separate Spark master service allocates resources. **The driver** runs on the submitting teammate's computer, and executors run on the worker computers.

## What you can demonstrate

| Big Data V | Evidence produced | Real vs simulated |
| --- | --- | --- |
| **Volume** | Input bytes, file count, and actual records processed | Real TLC data |
| **Variety** | Taxi records in Parquet joined to the taxi-zone lookup in CSV | Real TLC data |
| **Veracity** | Rows missing fields / with negative or zero distance, charge, invalid duration, etc. | Measured, rules are assumptions |
| **Value** | Busiest pickup hour/borough, charted trip patterns, average total charges | Calculated from data |
| **Variability** | Hourly, weekday and month-to-month changes | Measured patterns (more months strengthen this) |
| **Velocity (optional)** | File-based historical microbatch replay using Structured Streaming | **Simulated**, not live ingestion |

Your instructor may use a different definition of the V's: confirm that **Variability** is accepted before claiming it as a separate V. Visualizations are supporting evidence, not automatically an additional V.

## Quick start — no cluster required (recommended FIRST)

**Prerequisites:** Java 17, Python 3.10, Spark 3.5.3 (same combination already tested on the original Windows worker). `python -m pip install -r requirements.txt` installs Python dependencies. Install the Spark 3.5.3 binary distribution separately to `C:\Spark\spark-3.5.3-bin-hadoop3` (or edit the batch files).

### A. Test the code on synthetic sample data (no downloads)

Unzip the whole repository to **`C:\spark_v_project`**. From Command Prompt:

```cmd
cd /d C:\spark_v_project
python -m pip install -r requirements.txt
windows\00_RUN_LOCAL_SAMPLE.bat
```

The batch file generates 12 **synthetic** trips (6 accepted, 6 rejected) and runs Spark locally; output is in `outputs\sample\`.

Do not present sample trip counts as real NYC findings.

### B. Download official January 2024 TLC trips

```cmd
cd /d C:\spark_v_project
python scripts\download_data.py --months 2024-01
python scripts\check_data.py
windows\01_RUN_LOCAL_REAL.bat
```

Expected files appear under `outputs\real\` after a successful run. Their numerical values come from your data, not hard-coded estimates.

To increase **Volume** and support month-to-month **Variability**, run on ALL machines:

```cmd
python scripts\download_data.py --months 2024-01 2024-02 2024-03
```

Then rerun the local or cluster analysis. The analysis automatically detects the downloaded months.

### C. Connect the real master–worker cluster

**Read [docs/CLUSTER_SETUP.md](docs/CLUSTER_SETUP.md) before starting.**

1. Place **the repository at exactly `C:\spark_v_project` on every Windows PC** (master and workers).
2. Download the **same** monthly files into `C:\spark_v_project\data\raw` on every PC; compare SHA256 hashes from `python scripts\check_data.py`.
3. On a **trusted and mutually reachable private network**, run `windows\02_START_MASTER.bat` on the master PC; keep it open.
4. Run `windows\03_START_WORKER.bat` on each worker; enter current IPs; keep these terminals open.
5. Check the master dashboard at `http://MASTER_IP:8080` and confirm each worker is **ALIVE**.
6. On the master PC, open a NEW Command Prompt and run `windows\04_RUN_CLUSTER.bat`. The driver runs here (client mode), while worker executors process the input data.
7. Take screenshots of the dashboard's application, executors and completed tasks. Start with 2 total cores; for two 2-core workers, rerun the batch file with **4 total cores** to demonstrate tasks running on both workers.

**Why mirror data?** This simple classroom project uses local `file:///` storage rather than HDFS. Every worker must be able to read exactly the same absolute file paths. Spark does *not* automatically copy a local Parquet dataset from the master to every executor. This is a learning shortcut, not a production data architecture.

**Important firewall note:** registration on port 7077 is not enough for a real job. Worker machines must connect back to driver port 40000; block-manager communication (configured around 40001) must also be permitted between participating machines. Do not expose Spark to the public internet. University Wi-Fi may isolate devices.

### D. Build the graphs and auto-generated findings

```cmd
python scripts\plot_results.py --mode real
python scripts\write_findings.py --mode real
```

For GitHub portfolio evidence, after validating a **real-data** run use `python scripts\publish_results.py --confirm-real` to copy small charts and summaries into `docs/results/` (tracked by Git).

Then review `outputs\real\FINDINGS.md` and replace the **Interpretation** prompts with your own conclusions. Screenshots and report figures can be included in your submission; keep the big input data out of GitHub.

### E. Optional historical Velocity simulation

```cmd
windows\05_RUN_VELOCITY_DEMO.bat
```

Reads small synthetic trip records through Spark **Structured Streaming** in file-based microbatches. The output is `outputs\velocity_microbatches.csv`. This is an optional proof of a streaming API, **not evidence of actual real-time taxi ingestion**. Run the core pipeline first.

## Where to look

```text
nyc-taxi-spark-bigdata/
├── README.md                         # Start here
├── requirements.txt, LICENSE, .gitignore
├── scripts/
│   ├── download_data.py              # Get official TLC monthly files
│   ├── generate_sample.py            # Create offline synthetic fixture
│   ├── analyze.py                    # Spark cleaning, joins and V metrics
│   ├── plot_results.py               # CSV summaries -> 4 PNG charts
│   ├── write_findings.py             # Calculated findings template
│   ├── publish_results.py            # Copy small REAL outputs for GitHub
│   ├── check_environment.py          # Verify versions and paths
│   ├── check_data.py                 # Check worker data hashes
│   └── velocity_replay.py            # OPTIONAL simulated streaming
├── windows/
│   ├── 00_RUN_LOCAL_SAMPLE.bat
│   ├── 01_RUN_LOCAL_REAL.bat
│   ├── 02_START_MASTER.bat
│   ├── 03_START_WORKER.bat
│   ├── 04_RUN_CLUSTER.bat
│   └── 05_RUN_VELOCITY_DEMO.bat
├── data/raw/                         # Official input files (ignored by Git)
├── data/sample/                      # Generated test files (ignored by Git)
├── outputs/                          # Generated results/graphs (ignored by Git)
├── notebooks/01_guided_analysis.ipynb
├── START_HERE.txt                     # Shortest setup guide
├── tests/
└── docs/
    ├── results/                       # Empty until actual real-data run
    ├── CLUSTER_SETUP.md
    ├── BIG_DATA_V_MATRIX.md
    ├── REPORT_TEMPLATE.md
    ├── PRESENTATION_OUTLINE.md
    └── GITHUB_UPLOAD.md
```

## What the main analysis outputs

| Output | Purpose |
| --- | --- |
| `quality_report.json` | Original/valid/rejected row counts and per-check counts |
| `v_evidence.json` | Traceable evidence for every V + Spark master/version |
| `monthly_summary.csv` | Monthly counts and average/sum of total charges |
| `hourly_demand.csv` | Trips by pickup hour |
| `weekday_demand.csv` | Trips by weekday |
| `borough_demand.csv` | Trips by pickup borough via Parquet–CSV join |
| `top_15_pickup_zones.csv` | Most frequent pickup zones |
| `charts/*.png` | Four charts from **aggregated** results only |
| `FINDINGS.md` | Generated report stub with real measured counts |

## Run code quality checks

```cmd
python -m pytest -q
```

The pure Python tests work without Spark. Spark integration tests require Java, PySpark, and the generated sample data. In GitHub Actions, we run syntax and pure-unit checks; do not mistake this for verified multi-machine execution.

## Important limitations

- The input dataset is historical (January 2024 onward); results are not predictions or causality.
- TLC values may contain outliers and errors. Our rules remove *nonpositive* trip distances and total amounts, invalid/missing times and zone IDs, nonpositive durations, and pickup months outside the selected files. Report how many records these assumptions exclude.
- The **number of records** and chart values are generated by a real Spark run; we do not invent results.
- Mirrored local data is a temporary alternative to a distributed filesystem; it costs duplicate storage and can fail if filenames, paths, or hashes differ.
- The sample dataset is synthetic; the Velocity replay is simulated.
- An **ALIVE** worker is only a registration test. Confirm actual task execution via application/executor logs before claiming distributed execution.

## Official references

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [TLC Yellow Taxi data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
- [Apache Spark 3.5.3 standalone mode](https://dlcdn.apache.org/spark/docs/3.5.3/spark-standalone.html)
- [Apache Spark 3.5.3 documentation](https://spark.apache.org/docs/3.5.3/)

## License

MIT for the project's code (see `LICENSE`). Official NYC TLC records are **not redistributed** in this repository; download them from the city using the script.
