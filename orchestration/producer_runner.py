import subprocess
import time
import sys
from pathlib import Path

PRODUCER_ROOT = Path(__file__).resolve().parent.parent
PRODUCER_SCRIPT = PRODUCER_ROOT / "infrastructure" / "kafka" / "producer.py"


while True:
    try:
        subprocess.run(
            [sys.executable, str(PRODUCER_SCRIPT)],
            check=True
        )
        print("[SUCCESS] Producer completed.")

    except subprocess.CalledProcessError as e:
        print(f"[ERROR] Producer failed: {e}")

    time.sleep(10)

    