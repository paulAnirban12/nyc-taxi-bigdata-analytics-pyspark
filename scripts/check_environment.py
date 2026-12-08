"""Check project dependencies without starting a Spark cluster."""
import os
import platform
import sys
from pathlib import Path


def main():
    print("Operating system:", platform.platform())
    print("Python:", sys.version.split()[0])
    print("Python executable:", sys.executable)
    print("JAVA_HOME:", os.environ.get("JAVA_HOME", "NOT SET"))
    print("SPARK_HOME:", os.environ.get("SPARK_HOME", "NOT SET"))
    print("PYSPARK_PYTHON:", os.environ.get("PYSPARK_PYTHON", "NOT SET"))
    try:
        import pyspark
        print("PySpark:", pyspark.__version__)
    except ImportError:
        print("PySpark: NOT INSTALLED")
    for name in ("pandas", "numpy", "matplotlib"):
        try:
            module = __import__(name)
            print(f"{name}: {module.__version__}")
        except ImportError:
            print(f"{name}: NOT INSTALLED")
    spark_home = os.environ.get("SPARK_HOME")
    if spark_home:
        launch = "spark-submit.cmd" if os.name == "nt" else "spark-submit"
        print("Spark executable exists:", (Path(spark_home) / "bin" / launch).exists())


if __name__ == "__main__":
    main()
