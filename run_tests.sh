#!/usr/bin/env bash
# Run the full orchestrator test suite without any third-party dependencies.
set -euo pipefail

cd "$(dirname "$0")"
export PYTHONPATH="src${PYTHONPATH:+:${PYTHONPATH}}"

python3 -m unittest discover -s tests -v
