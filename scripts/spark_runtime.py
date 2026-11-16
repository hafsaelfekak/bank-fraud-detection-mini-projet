"""Configuration du runtime PySpark."""

import os
import sys


def pin_pyspark_runtime() -> str:
    import pyspark

    # Use the PySpark installation detected by Python.
    # Do not override SPARK_HOME with a Windows path.
    os.environ.pop("SPARK_HOME", None)

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ.pop("PYSPARK_DRIVER_PYTHON", None)

    return pyspark.__version__