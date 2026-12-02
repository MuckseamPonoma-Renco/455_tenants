#!/usr/bin/env python3
"""Issue a one-time pairing code for the owner's 311 Alerts Home Screen app."""

from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from packages.nyc311.push_device import start_pairing


if __name__ == "__main__":
    print(start_pairing())
