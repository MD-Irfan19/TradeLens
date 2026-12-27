<#
.SYNOPSIS
Run the TradeLens PySpark Parquet acceptance check with process-scoped Java/Hadoop/Python configuration.

.DESCRIPTION
Configurable through parameters or environment variables:
  - TRADELENS_JAVA_HOME / JAVA_HOME : Path to a supported LTS JDK (e.g., JDK 21). Java 24+ is rejected.
  - HADOOP_HOME                     : Path to Hadoop binaries containing bin\winutils.exe on Windows.
  - PYSPARK_PYTHON                  : Python interpreter path (defaults to .venv\Scripts\python.exe).
  - SPARK_LOCAL_IP                  : Local bind IP (defaults to 127.0.0.1).

Does not modify global/system environment variables or installed Java versions.
#>
[CmdletBinding()]
param(
    [string]$JavaHome = $env:TRADELENS_JAVA_HOME,
    [string]$HadoopHome = $env:HADOOP_HOME,
    [string]$PythonExe = $env:PYSPARK_PYTHON
)

$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

function Get-JavaMajor {
    param([string]$JavaBinary)
    $versionText = (& cmd /c "`"$JavaBinary`" -version 2>&1" | Out-String)
    if ($versionText -match 'version\s+"(\d+)') {
        return [int]$Matches[1]
    }
    return $null
}

# 1. Resolve Python interpreter
if (-not $PythonExe) {
    $PythonExe = Join-Path $RepoRoot ".venv\Scripts\python.exe"
}
if (-not (Test-Path $PythonExe)) {
    Write-Error "Python interpreter not found at '$PythonExe'. Set -PythonExe or PYSPARK_PYTHON, or create .venv."
    exit 1
}

# 2. Resolve supported JDK (prefer TRADELENS_JAVA_HOME, compatible JAVA_HOME, then Temurin/Oracle JDK 21 LTS)
if (-not $JavaHome -and $env:JAVA_HOME) {
    $candidateJava = Join-Path $env:JAVA_HOME "bin\java.exe"
    if (Test-Path $candidateJava) {
        $major = Get-JavaMajor -JavaBinary $candidateJava
        if ($major -and $major -lt 24) {
            $JavaHome = $env:JAVA_HOME
        }
    }
}
if (-not $JavaHome) {
    $jdkCandidates = @()
    foreach ($root in @("$env:ProgramFiles\Eclipse Adoptium", "$env:ProgramFiles\Java")) {
        if (Test-Path $root) {
            $jdkCandidates += Get-ChildItem -Path $root -Directory -Filter "jdk-21*" -ErrorAction SilentlyContinue
        }
    }
    if (-not $jdkCandidates) {
        foreach ($root in @("$env:ProgramFiles\Java")) {
            if (Test-Path $root) {
                $jdkCandidates += Get-ChildItem -Path $root -Directory -Filter "jdk-17*" -ErrorAction SilentlyContinue
                $jdkCandidates += Get-ChildItem -Path $root -Directory -Filter "jdk-22*" -ErrorAction SilentlyContinue
            }
        }
    }
    $selected = $jdkCandidates | Sort-Object Name -Descending | Select-Object -First 1
    if ($selected) {
        $JavaHome = $selected.FullName
    }
}
if (-not $JavaHome -or -not (Test-Path (Join-Path $JavaHome "bin\java.exe"))) {
    Write-Error (
        "No supported JDK (version < 24, e.g., JDK 21 LTS) found. " +
        "Install JDK 21 LTS or pass -JavaHome / set TRADELENS_JAVA_HOME."
    )
    exit 1
}
$selectedMajor = Get-JavaMajor -JavaBinary (Join-Path $JavaHome "bin\java.exe")
if ($selectedMajor -and $selectedMajor -ge 24) {
    Write-Error (
        "Java $selectedMajor at '$JavaHome' is incompatible with PySpark 4.1.x Hadoop local filesystem " +
        "(Subject.getSubject removed). Use JDK 21 LTS via -JavaHome or TRADELENS_JAVA_HOME."
    )
    exit 1
}

# 3. Resolve HADOOP_HOME with bin\winutils.exe
if (-not $HadoopHome) {
    $hadoopCandidates = @()
    if (Test-Path "C:\hadoop\bin\winutils.exe") {
        $HadoopHome = "C:\hadoop"
    }
    elseif (Test-Path "C:\hadoop") {
        $hadoopCandidates = Get-ChildItem -Path "C:\hadoop" -Directory -ErrorAction SilentlyContinue |
            Where-Object { Test-Path (Join-Path $_.FullName "bin\winutils.exe") } |
            Sort-Object Name -Descending
        if ($hadoopCandidates) {
            $HadoopHome = $hadoopCandidates[0].FullName
        }
    }
}
if (-not $HadoopHome -or -not (Test-Path (Join-Path $HadoopHome "bin\winutils.exe"))) {
    Write-Error (
        "HADOOP_HOME with bin\winutils.exe not found (checked '$HadoopHome'). " +
        "Set HADOOP_HOME or pass -HadoopHome pointing to a Windows Hadoop directory containing bin\winutils.exe."
    )
    exit 1
}

# 4. Set process-scoped environment and run check_spark.py
$env:JAVA_HOME = $JavaHome
$env:HADOOP_HOME = $HadoopHome
$env:PYSPARK_PYTHON = $PythonExe
$env:PYSPARK_DRIVER_PYTHON = if ($env:PYSPARK_DRIVER_PYTHON) { $env:PYSPARK_DRIVER_PYTHON } else { $PythonExe }
$env:SPARK_LOCAL_IP = if ($env:SPARK_LOCAL_IP) { $env:SPARK_LOCAL_IP } else { "127.0.0.1" }
$env:PATH = "$JavaHome\bin;$HadoopHome\bin;$env:PATH"

Write-Host "Running Spark check with JAVA_HOME='$env:JAVA_HOME', HADOOP_HOME='$env:HADOOP_HOME', PYSPARK_PYTHON='$env:PYSPARK_PYTHON'"
& $PythonExe (Join-Path $PSScriptRoot "check_spark.py")
exit $LASTEXITCODE
