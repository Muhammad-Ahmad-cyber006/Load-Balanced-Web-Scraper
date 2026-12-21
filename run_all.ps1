# Windows version of run_all.sh. Fast run:  .\run_all.ps1 --quick     Full run: .\run_all.ps1
# If PowerShell blocks the script:  powershell -ExecutionPolicy Bypass -File .\run_all.ps1 --quick
# Before a run: plug in the charger, set Power mode to "Best performance", close browsers and other big apps.
$ErrorActionPreference = "Stop"
python tests.py
python bench.py --experiments all @args
python plots.py
python dashboard.py
python sync_demos.py race
python sync_demos.py deadlock
