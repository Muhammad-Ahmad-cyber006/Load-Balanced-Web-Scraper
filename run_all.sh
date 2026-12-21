#!/usr/bin/env bash
# Full pipeline: run every experiment, then draw every graph.
# Use --quick for a fast smoke run (about a quarter of the URLs).
set -e
python tests.py
python bench.py --experiments all "$@"
python plots.py
python sync_demos.py race
python sync_demos.py deadlock
python dashboard.py
