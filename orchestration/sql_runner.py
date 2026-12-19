import subprocess
import time
import sys
from pathlib import Path

PROCESS_ROOT = Path(__file__).resolve().parent.parent
PROCESS_SCRIPT = PROCESS_ROOT / "orchestration" / "process_analytics.py" 

while True:
    try:
        subprocess.run(
            [sys.executable, str(PROCESS_SCRIPT)],
            check=True
        )
        print("[SUCCESS] Procedure completed.")

    except subprocess.CalledProcessError as e:
        print(f"[ERROR] Procedure failed: {e}")

    time.sleep(60)

    