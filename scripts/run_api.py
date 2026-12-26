"""Serve the Gold watchlist API on the demo warehouse. Run `task serve` first to build the demo data."""
import sys

import uvicorn

sys.path.insert(0, "src")
from edp.api import create_app

uvicorn.run(create_app("data/demo/warehouse"), host="127.0.0.1", port=8010, log_level="warning")
