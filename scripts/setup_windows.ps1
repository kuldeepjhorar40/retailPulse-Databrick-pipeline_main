# One-time setup so Spark can WRITE files on Windows (fixes winutils / NativeIO errors).
# Usage (PowerShell, from the project folder):
#   powershell -ExecutionPolicy Bypass -File scripts/setup_windows.ps1
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$bin  = Join-Path $root ".hadoop\bin"
New-Item -ItemType Directory -Force -Path $bin | Out-Null
$base = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin"
foreach ($f in "winutils.exe", "hadoop.dll") {
    Write-Host "Downloading $f ..."
    Invoke-WebRequest "$base/$f" -OutFile (Join-Path $bin $f)
}
[Environment]::SetEnvironmentVariable("HADOOP_HOME", (Join-Path $root ".hadoop"), "User")
Write-Host "Done. HADOOP_HOME = $(Join-Path $root '.hadoop')"
Write-Host "(run_pipeline.py also auto-detects this folder, so no restart is needed.)"
Write-Host "Java check:"; java -version
