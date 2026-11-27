"""Bloqueo POSIX portable (macOS/Linux), liberado por el sistema al salir."""
import fcntl
import os
from pathlib import Path
import subprocess
import sys
from comun import DATA

DATA.mkdir(parents=True,exist_ok=True)
with (DATA/'pipeline.lock').open('a') as lock:
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit('Pipeline ocupado')
    raise SystemExit(subprocess.call(['bash', *sys.argv[1:]], env={**os.environ, 'SECOP_LOCKED': '1'}))
