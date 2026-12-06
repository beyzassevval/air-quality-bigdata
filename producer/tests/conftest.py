import sys
from pathlib import Path

# Make producer/ modules importable when pytest is run from the repo root or producer/.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
