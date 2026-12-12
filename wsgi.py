from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parent
DASHBOARD_DIR = PROJECT_ROOT / "dashboard"

# Make dashboard modules and project modules importable.
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(DASHBOARD_DIR))

from app import app as dash_app

server = dash_app.server
