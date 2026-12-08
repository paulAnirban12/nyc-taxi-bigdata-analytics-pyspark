@echo off
setlocal
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
echo ==== SPARK WORKER - TRUSTED PRIVATE NETWORK ONLY ====
ipconfig | findstr /C:"IPv4 Address"
set /p MASTER_IP=Enter the teammate MASTER IP: 
set /p WORKER_IP=Enter THIS worker's IPv4 address: 
if "%MASTER_IP%"=="" exit /b 1
if "%WORKER_IP%"=="" exit /b 1
if not exist "%SPARK_HOME%\bin\spark-class.cmd" (
  echo ERROR: Spark not found at %SPARK_HOME%
  exit /b 1
)
echo Testing TCP connection to Spark Master port 7077...
powershell -NoProfile -Command "if (-not (Test-NetConnection '%MASTER_IP%' -Port 7077 -InformationLevel Quiet)) { exit 1 }"
if errorlevel 1 (
  echo ERROR: Cannot reach master. Confirm master is up and network/firewall permits communication.
  exit /b 1
)
echo Connection passed. Starting worker (2 cores, 2g RAM).
echo Keep this window OPEN.
"%SPARK_HOME%\bin\spark-class.cmd" org.apache.spark.deploy.worker.Worker --host %WORKER_IP% --port 7078 --webui-port 8081 --cores 2 --memory 2g spark://%MASTER_IP%:7077
endlocal
