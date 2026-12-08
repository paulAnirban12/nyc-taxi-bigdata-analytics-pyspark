@echo off
setlocal
cd /d "%~dp0.."
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
python scripts\generate_sample.py || exit /b 1
"%SPARK_HOME%\bin\spark-submit.cmd" --master "local[2]" scripts\velocity_replay.py --reset
endlocal
