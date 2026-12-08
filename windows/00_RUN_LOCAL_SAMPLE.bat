@echo off
setlocal
cd /d "%~dp0.."
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
if not exist "%SPARK_HOME%\bin\spark-submit.cmd" (
  echo ERROR: Update SPARK_HOME in this batch file to your actual Spark folder.
  exit /b 1
)
python scripts\generate_sample.py || exit /b 1
"%SPARK_HOME%\bin\spark-submit.cmd" --master "local[2]" scripts\analyze.py --mode sample || exit /b 1
python scripts\plot_results.py --mode sample || exit /b 1
python scripts\write_findings.py --mode sample || exit /b 1
echo.
echo SUCCESS: Inspect outputs\sample\FINDINGS.md and outputs\sample\charts\
endlocal
