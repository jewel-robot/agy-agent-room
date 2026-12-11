#!/usr/bin/env python3
"""Entrypoint for the Agent Room Antigravity MCP server."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.server import main


if __name__ == "__main__":
    main()
