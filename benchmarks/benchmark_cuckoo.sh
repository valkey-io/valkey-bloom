#!/usr/bin/env sh
set -eu
exec python3 "$(dirname "$0")/cuckoo_comparison.py" "$@"
