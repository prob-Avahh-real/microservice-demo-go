#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PATH="${PATH}:/usr/local/go/bin"
go test -tags=e2e -timeout 10m -count=1 -v ./e2e
