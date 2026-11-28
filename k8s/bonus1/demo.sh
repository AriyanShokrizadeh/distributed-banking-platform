#!/usr/bin/env bash
set -euo pipefail

export BANKING_BONUS=bonus1
exec bash "$(dirname -- "${BASH_SOURCE[0]}")/../demo.sh" "$@"
