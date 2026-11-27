# Tests run at demo speed on the default pool settings: no GEN_* variable from the shell leaks into them.
import os
import sys
from pathlib import Path

for key in [k for k in os.environ if k.startswith("GEN_")]:
    del os.environ[key]
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
