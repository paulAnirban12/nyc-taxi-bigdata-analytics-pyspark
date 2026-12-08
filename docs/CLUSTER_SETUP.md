# Windows Spark 3.5.3 Cluster — Master + Workers

> This section is for a trusted, mutually reachable private network. Spark standalone has no default authentication. **Never expose port 7077 (or driver/executor services) to the public internet.**

## A. Before starting

1. Each computer has **Java 17**, Spark **3.5.3**, Python **3.10**; run `python scripts/check_environment.py`.
2. Put this entire project in **the same absolute directory `C:\spark_v_project` on EVERY computer**.
3. Run `python scripts/download_data.py --months 2024-01` on EVERY computer, or copy identical official files into `data\raw`.
4. Compare checksums with `python scripts/check_data.py` on ALL machines.
5. Connect the computers to the same trusted private Wi-Fi/LAN (some campus networks isolate clients).
6. On ALL machines run `ipconfig` and identify active Wi-Fi IPv4. IPs often change when Wi-Fi changes.
7. Record current master IP and each worker IP. Avoid stale previous addresses.

## B. Master PC — Command Prompt #1

Change `MASTER_IP` to its actual current IPv4; do not enter angle brackets.

```cmd
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
set "MASTER_IP=REPLACE_WITH_CURRENT_MASTER_IPV4"
"%SPARK_HOME%\bin\spark-class.cmd" org.apache.spark.deploy.master.Master --host %MASTER_IP% --port 7077 --webui-port 8080
```

Or double-click `windows\02_START_MASTER.bat` and enter the IP. Keep this terminal running. Master dashboard at `http://MASTER_IP:8080`.

## C. EACH worker PC — Command Prompt

```cmd
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
set "MASTER_IP=REPLACE_WITH_CURRENT_MASTER_IPV4"
set "WORKER_IP=REPLACE_WITH_THIS_WORKER_IPV4"
powershell -NoProfile -Command "Test-NetConnection %MASTER_IP% -Port 7077"
```

Continue ONLY if `TcpTestSucceeded : True`:

```cmd
"%SPARK_HOME%\bin\spark-class.cmd" org.apache.spark.deploy.worker.Worker --host %WORKER_IP% --port 7078 --webui-port 8081 --cores 2 --memory 2g spark://%MASTER_IP%:7077
```

Or use `windows\03_START_WORKER.bat`. Keep running. Each worker independently sees the same named local dataset path. If the machine has little RAM, offer less than 2g.

## D. Master PC — Command Prompt #2: Submit analysis

Do this only after the master dashboard lists the workers as **ALIVE**.

```cmd
cd /d C:\spark_v_project
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
set "MASTER_IP=REPLACE_WITH_CURRENT_MASTER_IPV4"
"%SPARK_HOME%\bin\spark-submit.cmd" --master spark://%MASTER_IP%:7077 --deploy-mode client --executor-memory 1g --total-executor-cores 2 --conf spark.driver.host=%MASTER_IP% --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.port=40000 --conf spark.blockManager.port=40001 scripts\analyze.py --mode real
```

Or use `windows\04_RUN_CLUSTER.bat`.

**Client mode**: The submitting PC hosts the driver. Workers run executor processes and actually compute tasks. The `--total-executor-cores 2` setting intentionally starts small and may schedule work on **just one worker**. Once it runs, set `--total-executor-cores 4` for two workers with 2 cores each and verify tasks/executors on **both**. The interactive batch file prompts you for the total cores.

## E. Network / Windows Firewall

There are multiple independent Spark communications:

- Worker ➝ Master on **TCP 7077** (registration).
- Browser ➝ Master on **TCP 8080** (dashboard, optional).
- Master/driver PC listens on **TCP 40000** (driver RPC). Workers must reach it.
- Block-manager port is set to **40001**; workers/executors need to reach required block managers, often across machines.
- Worker service uses **TCP 7078** and Web UI **8081**; master/driver may need them on the same network.
- Other dynamic ports may arise. Resolve specific firewall errors rather than disabling security globally.

For connection problems on a trusted private network, ask the machine owner/administrator to allow *only needed local TCP ports* restricted to the other machines' current private IPs. Do not blindly open them on public profiles or university networks.

If `Test-NetConnection` is False, stop: master might be off; Wi-Fi might isolate machines; firewall might block traffic. If True but the job cannot run, verify **both directions**: worker ➝ master (7077 / driver 40000), master ➝ worker (worker ports), and worker ↔ worker as needed. An `ALIVE` label alone is not proof the workers executed a job.

## F. The important local-files limitation

This project uses `file:///C:/spark_v_project/data/raw/yellow_tripdata_2024-01.parquet`. Every worker must have this exact file at the exact same path. Spark reads remote executor files from each worker; the Parquet file on the submitting PC isn't magically replicated to remote workers.

Also, the script collects ONLY small aggregate results to the driver and writes CSV/JSON **on the master/driver PC**. Never write distributed Spark output directly into a `file:///` directory on separate machines unless you explicitly understand the consequences.

**Long-term improvement:** Store the data on HDFS or shared object storage and use an appropriate distributed storage URI. That's outside the easiest classroom version.

## G. Evidence to capture

- Screenshot of master dashboard showing all worker names/cores/ALIVE.
- Screenshot of a completed application with executor information or tasks on the worker.
- `outputs\real\quality_report.json`, CSVs and charts.
- List of file sizes/record counts from the actual processed files.
- A short paragraph explaining the difference between master, driver, executor, and worker.

## H. Stop/restart / Wi-Fi change

Press **Ctrl+C** in worker terminals and the master terminal. After changing Wi-Fi, use `ipconfig` again, start master with NEW IP, then start workers with NEW IPs and rerun connectivity tests. You do not need to reinstall Spark.
