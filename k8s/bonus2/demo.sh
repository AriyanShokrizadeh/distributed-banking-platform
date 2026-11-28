#!/usr/bin/env bash
set -euo pipefail

export BANKING_BONUS=bonus2
exec bash "$(dirname -- "${BASH_SOURCE[0]}")/../demo.sh" "$@"
