@echo off
setlocal
cd /d "%~dp0.."
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
echo ==== SUBMIT TAXI ANALYSIS TO SPARK CLUSTER ====
ipconfig | findstr /C:"IPv4 Address"
set /p MASTER_IP=Enter this MASTER computer's IPv4 address: 
if "%MASTER_IP%"=="" exit /b 1
if not exist "data\raw\yellow_tripdata_2024-01.parquet" (
  echo ERROR: Download the official data first on ALL machines.
  exit /b 1
)
echo IMPORTANT: The exact same data files and project path must exist on ALL workers.
echo IMPORTANT: Verify every worker is ALIVE before running this.
echo Use 2 cores for initial test, 4 total cores when 2 workers each offer 2 cores.
set /p TOTAL_CORES=Total executor cores [2]: 
if "%TOTAL_CORES%"=="" set "TOTAL_CORES=2"
"%SPARK_HOME%\bin\spark-submit.cmd" --master spark://%MASTER_IP%:7077 --deploy-mode client --executor-memory 1g --total-executor-cores %TOTAL_CORES% --conf spark.driver.host=%MASTER_IP% --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.port=40000 --conf spark.blockManager.port=40001 scripts\analyze.py --mode real
if errorlevel 1 (
  echo ERROR: Job failed. Read docs\CLUSTER_SETUP.md for network and file checks.
  exit /b 1
)
python scripts\plot_results.py --mode real || exit /b 1
python scripts\write_findings.py --mode real || exit /b 1
echo SUCCESS: Report under outputs\real\
endlocal
