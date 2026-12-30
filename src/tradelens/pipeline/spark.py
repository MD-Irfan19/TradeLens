"""Local PySpark session factory and Windows/JDK preflight checks."""

import os
import re
import shutil
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path

from pyspark.sql import SparkSession

from tradelens.common.exceptions import PipelineError


@dataclass(frozen=True, slots=True)
class SparkExecutionInfo:
    """Metadata describing local PySpark session execution (architectural choice)."""

    used_spark: bool
    master: str
    app_name: str
    spark_version: str | None
    shuffle_partitions: int
    java_version_major: int | None
    note: str = (
        "PySpark runs in local mode for architectural scalability and multi-reporter "
        "batch execution; current Phase 3 data volume does not require distributed compute."
    )

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def _resolve_java_executable() -> str | None:
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        exe_name = "java.exe" if sys.platform == "win32" else "java"
        candidate = Path(java_home) / "bin" / exe_name
        if candidate.is_file():
            return str(candidate)
    return shutil.which("java")


def detect_java_major(java_exe: str) -> int | None:
    """Inspect `java -version` output to detect the active JDK major version."""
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


def verify_spark_environment() -> tuple[str, str, int | None]:
    """Validate Python, Java (<24), and Windows HADOOP_HOME before starting JVM."""
    python_exe = os.environ.get("PYSPARK_PYTHON") or sys.executable
    driver_python_exe = os.environ.get("PYSPARK_DRIVER_PYTHON") or python_exe
    os.environ["PYSPARK_PYTHON"] = python_exe
    os.environ["PYSPARK_DRIVER_PYTHON"] = driver_python_exe
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    java_exe = _resolve_java_executable()
    if java_exe is None:
        raise PipelineError(
            "Java executable not found. Set JAVA_HOME to a supported LTS JDK (e.g., JDK 21) "
            "before running PySpark stages."
        )

    java_major = detect_java_major(java_exe)
    if java_major is not None and java_major >= 24:
        raise PipelineError(
            f"Detected Java {java_major} at {java_exe}. PySpark 4.1.x Hadoop local filesystem "
            "fails on Java 24+ (Subject.getSubject removed). Run with JDK 21 LTS via JAVA_HOME "
            "or scripts/check_spark.ps1."
        )

    if sys.platform == "win32":
        hadoop_home = os.environ.get("HADOOP_HOME")
        if not hadoop_home:
            raise PipelineError(
                "HADOOP_HOME is not set. PySpark Parquet writes on Windows require HADOOP_HOME "
                "pointing to a Hadoop directory containing bin\\winutils.exe."
            )
        winutils = Path(hadoop_home) / "bin" / "winutils.exe"
        if not winutils.is_file():
            raise PipelineError(f"Hadoop winutils.exe not found at {winutils}.")

    return python_exe, driver_python_exe, java_major


@contextmanager
def local_spark_session(
    *,
    app_name: str = "tradelens-pipeline",
    master: str = "local[*]",
    shuffle_partitions: int = 8,
) -> Iterator[tuple[SparkSession, int | None]]:
    """Create and reliably stop a local PySpark session configured for dynamic overwrite."""
    python_exe, driver_python_exe, java_major = verify_spark_environment()
    spark = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", driver_python_exe)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        yield spark, java_major
    finally:
        spark.stop()
