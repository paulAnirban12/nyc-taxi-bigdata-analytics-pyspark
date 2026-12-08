# Project Report Template (fill using actual output)

**Title:** NYC Yellow Taxi Big Data Analytics with Apache Spark

**Team members:** [Add full names and roles]

**Course / professor / date:** [Add details]

## 1. Abstract (150–200 words)
Describe the question, official dataset, cluster setup, methods, top calculated findings and limitations. Do not invent results.

## 2. Introduction and Objectives
- Why city-scale trip data is a Big Data problem.
- Problem: identify demand patterns and evaluate data quality.
- Objective: demonstrate several Big Data V's with Spark.

## 3. Data Source and Description
- Official NYC TLC data page: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Yellow Taxi monthly Parquet files (list months and file sizes from `quality_report.json`).
- Taxi zone lookup CSV with LocationID, Borough and Zone.
- Number of raw trip rows: [Use actual `raw_rows`].
- Data dictionary and known limitations.

## 4. Architecture and Environment
- Master: [OS, Spark version, cores, memory, CURRENT IP at test time]
- Worker(s): [OS, cores, memory, count]
- Standalone Spark 3.5.3; Java 17; Python 3.10.
- Driver on submitting machine (client mode); executors on workers.
- Local files mirrored to identical absolute paths, not HDFS.
- Screenshots of workers ALIVE and tasks executing.

## 5. Methodology
1. Download official Parquet and zone CSV on every machine.
2. Run local sample and local-real checks.
3. Start real master–worker cluster and submit job.
4. Apply data-quality rules and record rejected counts.
5. Aggregate monthly, hourly, weekday, borough and zone summaries.
6. Produce PNG charts from small aggregates on driver.
7. Optional file-based streaming replay on sample records.

## 6. Big Data V Results
Use the [V matrix](BIG_DATA_V_MATRIX.md). Add actual numbers and figures.

### 6.1 Volume
[record count, bytes, files, month range]

### 6.2 Variety
[explain Parquet–CSV join and show borough outputs]

### 6.3 Veracity
[quality report; rejected vs accepted and overlapping categories]

### 6.4 Value
[peak hour, busiest borough, interpretation and relevance]

### 6.5 Variability
[hourly, weekday, month differences; with at least two months for monthly comparison]

### 6.6 Velocity (optional)
[replay screenshots and explicit statement: simulated historical records, NOT a live stream]

## 7. Results and Discussion
- Present three or four charts, not raw code dumps.
- Explain what **each** chart means and what limitations remain.
- Reflect on cluster computation (which workers actually executed tasks).

## 8. Limitations
- Historical data, local file copies, possible bad records, chosen filters, small cluster.
- No real-time feed unless separately integrated.
- No claim that Spark is universally faster than single-machine Pandas.

## 9. Conclusion
Summarize which V's were evidenced and what the team successfully built.

## References
- Official TLC Trip Record Data page
- Official TLC Yellow Taxi data dictionary
- Apache Spark 3.5.3 documentation

## Appendix
- GitHub repository link
- Key commands
- Screenshot of cluster dashboard and Spark application
- Summary tables / checksums
