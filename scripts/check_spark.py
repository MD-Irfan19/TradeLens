"""Phase 1 PySpark local Parquet read/write acceptance check."""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def _resolve_java_executable() -> str | None:
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        candidate = Path(java_home) / "bin" / ("java.exe" if sys.platform == "win32" else "java")
        if candidate.is_file():
            return str(candidate)
    return shutil.which("java")


def _detect_java_major(java_exe: str) -> int | None:
    try:
        proc = subprocess.run(
            [java_exe, "-version"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except OSError:
        return None
    output = f"{proc.stdout}\n{proc.stderr}"
    match = re.search(r'version\s+"(\d+)', output)
    return int(match.group(1)) if match else None


def _preflight_check() -> tuple[str, str]:
    python_exe = os.environ.get("PYSPARK_PYTHON") or sys.executable
    driver_python_exe = os.environ.get("PYSPARK_DRIVER_PYTHON") or python_exe
    os.environ["PYSPARK_PYTHON"] = python_exe
    os.environ["PYSPARK_DRIVER_PYTHON"] = driver_python_exe

    java_exe = _resolve_java_executable()
    if java_exe is None:
        raise RuntimeError(
            "Java executable not found. Install a supported LTS JDK (e.g., JDK 21) "
            "and set JAVA_HOME (or run scripts/check_spark.ps1 on Windows)."
        )

    java_major = _detect_java_major(java_exe)
    if java_major is not None and java_major >= 24:
        raise RuntimeError(
            f"Detected Java {java_major} at {java_exe}. PySpark 4.1.x Hadoop local filesystem "
            "fails on Java 24+ ('UnsupportedOperationException: getSubject is not supported'). "
            "Set JAVA_HOME to a supported LTS JDK (such as JDK 21) or run scripts/check_spark.ps1."
        )

    if sys.platform == "win32":
        hadoop_home = os.environ.get("HADOOP_HOME")
        if not hadoop_home:
            raise RuntimeError(
                "HADOOP_HOME is not set. PySpark Parquet writes on Windows require HADOOP_HOME "
                "pointing to a Hadoop directory containing bin\\winutils.exe "
                "(or run scripts/check_spark.ps1)."
            )
        winutils = Path(hadoop_home) / "bin" / "winutils.exe"
        if not winutils.is_file():
            raise RuntimeError(
                f"Hadoop winutils.exe not found at {winutils}. Verify HADOOP_HOME contains "
                "bin\\winutils.exe."
            )

    return python_exe, driver_python_exe


def main() -> None:
    """Create a 2-row DataFrame, write Parquet, read it back, and print row count."""
    python_exe, driver_python_exe = _preflight_check()

    output_dir = Path("data") / "cache" / "_spark_check"
    output_dir.parent.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("tradelens-check")
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", driver_python_exe)
        .getOrCreate()
    )

    try:
        df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"])
        df.write.mode("overwrite").parquet(output_dir.as_posix())
        print(spark.read.parquet(output_dir.as_posix()).count())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
