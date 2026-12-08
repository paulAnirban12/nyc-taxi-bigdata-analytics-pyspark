@echo off
setlocal
cd /d "%~dp0.."
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
if not exist "data\raw\yellow_tripdata_2024-01.parquet" (
  echo ERROR: Download first: python scripts\download_data.py --months 2024-01
  exit /b 1
)
"%SPARK_HOME%\bin\spark-submit.cmd" --master "local[2]" scripts\analyze.py --mode real || exit /b 1
python scripts\plot_results.py --mode real || exit /b 1
python scripts\write_findings.py --mode real || exit /b 1
echo.
echo SUCCESS: Inspect outputs\real\FINDINGS.md and charts\
endlocal
