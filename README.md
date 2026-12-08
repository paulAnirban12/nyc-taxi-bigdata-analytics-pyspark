# NYC Yellow Taxi | Big Data Analytics with PySpark

**An End-to-End Data Engineering & Analytics Portfolio Project**

**Technologies:** Python 3.10 · Apache Spark 3.5.3 · PySpark · Spark DataFrames · Pandas · Matplotlib

**Execution Environment:** Windows · Apache Spark Local Mode (`local[2]`)

---

## 1. Project Overview

This project presents an end-to-end Big Data analytics pipeline using official New York City Yellow Taxi trip records from January to March 2024.

The objective is to demonstrate how Apache Spark can efficiently process millions of records, evaluate data quality, combine multiple datasets, and extract meaningful insights about taxi demand and fares.

**Research Question:**

*When and where is NYC Yellow Taxi demand highest, and how do data-quality rules affect the records used for analysis?*

The complete analysis was successfully executed on a single computer using Apache Spark's local execution mode.

## 2. Key Achievements

| Metric | Result |
|---|---:|
| Total taxi records processed | **9,554,778** |
| Valid records retained | **9,232,808** |
| Records rejected | **321,970** |
| Data rejection rate | **3.37%** |
| Period analyzed | January–March 2024 |
| Parquet files processed | 3 |
| Combined Parquet file size | 160.39 MB |
| Analytical charts generated | 4 |
| Automated tests | **5 passed** |

These results come from processing the actual NYC TLC dataset using Spark, rather than the synthetic data used for testing.

The data-validation rules are project assumptions, and rejected records do not necessarily indicate fraudulent trips.

---

## 3. Data Processing Architecture

The project follows a structured data engineering pipeline.

```text
      Official NYC TLC Dataset
                 |
        +--------+--------+
        |                 |
   Parquet Files      CSV Zone Lookup
   (Taxi Trips)       (Location Data)
        |                 |
        +--------+--------+
                 |
                 v
       Spark DataFrame Ingestion
                 |
                 v
       Data Quality Validation
                 |
                 v
        Data Cleaning & Filtering
                 |
                 v
       Join Taxi and Zone Data
                 |
                 v
      Spark DataFrame Aggregations
                 |
                 v
        CSV and JSON Reports
                 |
                 v
        Matplotlib Visualizations
                 |
                 v
         GitHub Portfolio
```

Apache Spark performs the large-scale transformations and aggregations. Only the small aggregated results are exported for reporting and visualization.

## 4. Big Data V's Demonstrated

| Big Data V | Implementation |
|---|---|
| **Volume** | Processed over 9.55 million taxi records across three monthly datasets |
| **Variety** | Combined Parquet trip records with a CSV taxi-zone lookup |
| **Veracity** | Identified missing and invalid records using data-quality rules |
| **Value** | Extracted demand patterns and average charge statistics |
| **Variability** | Compared demand across hours, weekdays, and months |
| **Velocity (Optional)** | Includes an experimental file-based Structured Streaming replay |

The five principal dimensions are demonstrated through the completed batch analysis.

The optional Velocity demonstration uses simulated historical data, not a live taxi data stream.

---

## 5. Data Cleaning and Validation

Real-world data often contains missing values, invalid measurements, and inconsistent records.

This project applies validation rules to identify records that could affect analytical results.

### Data Quality Results

| Quality metric | Records |
|---|---:|
| Total records | 9,554,778 |
| Valid records | 9,232,808 |
| Rejected records | 321,970 |
| Invalid trip distance | 215,764 |
| Invalid charges | 117,187 |
| Invalid trip duration | 2,801 |
| Records outside selected months | 21 |
| Missing timestamps | 0 |
| Missing pickup-zone IDs | 0 |

Individual issue counts may overlap. Each rejected record is counted only once in the total rejection figure.

The complete quality report is available in [quality_report.json](docs/results/quality_report.json).

---

## 6. Exploratory Data Analysis and Findings

### 6.1 Monthly Taxi Demand

The analysis compares valid Yellow Taxi trips across January, February, and March 2024.

| Month | Valid trips | Average distance (miles) | Average total charge (USD) |
|---|---:|---:|---:|
| January | 2,871,902 | 3.73 | $27.33 |
| February | 2,906,302 | 3.96 | $27.20 |
| March | 3,454,604 | 4.64 | $27.76 |

**Finding:** March recorded approximately 20.3% more valid taxi trips than January.

This demonstrates that trip demand varied across the selected months. The difference does not, by itself, establish its cause.

![Monthly Taxi Demand](docs/results/charts/monthly_demand.png)

### 6.2 Hourly Taxi Demand

The project calculates taxi pickup frequency across all 24 hours of the day.

This analysis helps identify high-demand periods and variations in passenger activity.

![Hourly Taxi Demand](docs/results/charts/hourly_demand.png)

### 6.3 Weekday Taxi Demand

Taxi trips are grouped by weekday to compare demand patterns throughout the week.

![Weekday Taxi Demand](docs/results/charts/weekday_demand.png)

Weekday totals represent the number of trips across the selected period, rather than the average number per individual weekday.

### 6.4 Borough-Level Demand

Taxi-trip records are joined with the NYC taxi-zone lookup dataset to identify pickup locations.

This demonstrates how combining datasets can produce geographically meaningful results.

![Borough Taxi Demand](docs/results/charts/borough_demand.png)

The pipeline also generates a list of the top 15 taxi pickup zones.

Detailed results are available in [docs/results](docs/results/).

---

## 7. Technologies Used

| Technology | Purpose |
|---|---|
| Python 3.10 | Programming language |
| Apache Spark 3.5.3 | Large-scale data processing |
| PySpark | Python interface to Apache Spark |
| Spark DataFrames | Filtering, joins, and aggregations |
| Spark SQL functions | Counts, averages, sums, date transformations |
| Pandas | Working with small aggregated datasets |
| Matplotlib | Data visualization |
| Pytest | Automated testing |
| Git and GitHub | Version control and project documentation |

---

## 8. How to Run the Project

The following instructions use Windows Command Prompt. Git Bash can also be used for Git operations.

### Step 1 — Clone the repository

```bash
git clone https://github.com/paulAnirban12/nyc-taxi-bigdata-analytics-pyspark.git
```

For the provided Windows batch files, place the project at:

```text
C:\spark_v_project
```

### Step 2 — Install requirements

Install Java 17, Python 3.10, and Apache Spark 3.5.3.

The batch scripts expect the Spark installation at:

```text
C:\Spark\spark-3.5.3-bin-hadoop3
```

Install the Python dependencies:

```cmd
cd /d C:\spark_v_project
python -m pip install -r requirements.txt
```

### Step 3 — Run the sample analysis

Before downloading the full dataset, test the pipeline using the synthetic sample:

```cmd
windows\00_RUN_LOCAL_SAMPLE.bat
```

This generates 12 sample records and tests the data-validation and analysis pipeline.

The sample dataset is intended only for testing.

### Step 4 — Download the real NYC Taxi data

```cmd
python scripts\download_data.py --months 2024-01 2024-02 2024-03
```

Verify the downloaded files:

```cmd
python scripts\check_data.py
```

The official datasets are downloaded into:

```text
data\raw\
```

The raw datasets are excluded from GitHub to keep the repository lightweight.

### Step 5 — Run the Spark analysis

```cmd
windows\01_RUN_LOCAL_REAL.bat
```

This runs the analysis using Spark in local mode.

The main outputs are saved in:

```text
outputs\real\
```

### Step 6 — Generate visualizations

```cmd
python scripts\plot_results.py --mode real
```

The charts are saved under:

```text
outputs\real\charts\
```

### Step 7 — Generate findings

```cmd
python scripts\write_findings.py --mode real
```

This generates a findings report based on the calculated results.

### Step 8 — Run automated tests

```cmd
python -m pytest -q
```

In the tested local environment, all five automated tests passed.

### Step 9 — Prepare results for GitHub

After verifying the real-data output:

```cmd
python scripts\publish_results.py --confirm-real
```

This copies selected charts and reports into the tracked `docs/results/` folder.

---

## 9. Repository Structure

```text
nyc-taxi-bigdata-analytics-pyspark/
|
|-- README.md
|-- requirements.txt
|-- LICENSE
|-- .gitignore
|
|-- scripts/
|   |-- download_data.py
|   |-- check_data.py
|   |-- generate_sample.py
|   |-- analyze.py
|   |-- plot_results.py
|   |-- write_findings.py
|   |-- publish_results.py
|   |-- check_environment.py
|   |-- velocity_replay.py
|
|-- notebooks/
|   |-- 01_guided_analysis.ipynb
|
|-- tests/
|   |-- test_pure.py
|   |-- test_spark_pipeline.py
|
|-- windows/
|   |-- 00_RUN_LOCAL_SAMPLE.bat
|   |-- 01_RUN_LOCAL_REAL.bat
|   |-- 02_START_MASTER.bat
|   |-- 03_START_WORKER.bat
|   |-- 04_RUN_CLUSTER.bat
|   |-- 05_RUN_VELOCITY_DEMO.bat
|
|-- docs/
|   |-- results/
|   |   |-- quality_report.json
|   |   |-- v_evidence.json
|   |   |-- monthly_summary.csv
|   |   |-- hourly_demand.csv
|   |   |-- weekday_demand.csv
|   |   |-- borough_demand.csv
|   |   |-- top_15_pickup_zones.csv
|   |   |-- charts/
|   |
|   |-- BIG_DATA_V_MATRIX.md
|   |-- CLUSTER_SETUP.md
|   |-- REPORT_TEMPLATE.md
|   |-- PRESENTATION_OUTLINE.md
|   |-- GITHUB_UPLOAD.md
|
|-- data/
|   |-- raw/
|   |-- sample/
|
|-- outputs/
|
|-- .github/
    |-- workflows/
        |-- validation.yml
```

## 10. Code Quality and Reproducibility

The repository includes automated tests covering Python functions and the Spark data-processing pipeline.

During local testing:

```text
5 passed in 21.16s
```

The project also contains a GitHub Actions workflow for automated checks.

Raw datasets are excluded through `.gitignore`. The data downloader and analysis scripts allow the results to be reproduced using the original open-data source.

---

## 11. Optional Extensions

### Multi-Computer Spark Cluster

The repository includes Windows master–worker scripts for future experiments with Spark standalone cluster mode.

These scripts are provided as an optional extension.

The published analytical results were generated on one computer using `local[2]`, and no multi-computer performance improvement is claimed.

### Simulated Streaming

The repository also includes an optional Spark Structured Streaming example.

```cmd
windows\05_RUN_VELOCITY_DEMO.bat
```

This uses synthetic file-based micro-batches to demonstrate streaming concepts.

It is not a live NYC taxi streaming system and is not included in the reported batch-analysis results.

---

## 12. Project Limitations

- The analysis uses historical Yellow Taxi trip records from January–March 2024.
- The results do not represent all transportation or ride-hailing services in New York City.
- The project does not predict future taxi demand.
- Data-validation rules may exclude legitimate edge cases.
- Month-to-month trip counts are not adjusted for differences in the number of calendar days.
- Average total charges are not equivalent to driver earnings or profit.
- The analysis was executed using Spark local mode, not a verified multi-computer cluster.
- The optional Velocity implementation demonstrates simulated streaming rather than live data ingestion.

---

## 13. Future Improvements

Potential enhancements include:

- Expanding the analysis to a full year of NYC Taxi data.
- Implementing demand forecasting using Spark MLlib.
- Building an interactive dashboard with Streamlit or Power BI.
- Adding geospatial visualizations of pickup locations.
- Benchmarking Spark performance under different local configurations.
- Experimenting with distributed execution across multiple computers.
- Integrating an actual streaming source for near-real-time processing.

---

## 14. References

- [NYC Taxi and Limousine Commission — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [NYC TLC Yellow Taxi Data Dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
- [Apache Spark 3.5.3 Documentation](https://spark.apache.org/docs/3.5.3/)
- [Apache Spark Standalone Cluster Documentation](https://spark.apache.org/docs/3.5.3/spark-standalone.html)

---

## 15. License

This project's code is available under the [MIT License](LICENSE).

The official NYC TLC datasets are not redistributed in this repository and must be downloaded separately from the original data provider.