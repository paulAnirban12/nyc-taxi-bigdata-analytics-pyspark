@echo off
setlocal
set "SPARK_HOME=C:\Spark\spark-3.5.3-bin-hadoop3"
echo ==== SPARK MASTER - TRUSTED PRIVATE NETWORK ONLY ====
echo Your IP can change after switching Wi-Fi.
ipconfig | findstr /C:"IPv4 Address"
set /p MASTER_IP=Enter this MASTER computer's current IPv4 address: 
if "%MASTER_IP%"=="" exit /b 1
if not exist "%SPARK_HOME%\bin\spark-class.cmd" (
  echo ERROR: Spark not found at %SPARK_HOME%
  exit /b 1
)
echo Master UI: http://%MASTER_IP%:8080
echo Cluster URL: spark://%MASTER_IP%:7077
echo Keep this window OPEN.
"%SPARK_HOME%\bin\spark-class.cmd" org.apache.spark.deploy.master.Master --host %MASTER_IP% --port 7077 --webui-port 8080
endlocal
