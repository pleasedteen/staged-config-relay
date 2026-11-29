#!/usr/bin/env bash
# One-command local verification. Builds the current TypeScript plus the
# archived generation-1 bundle, then runs:
#   1. the deterministic end-to-end scenario (dist/verify.js)
#   2. the mixed-version / in-place migration scenario (dist/upgrade-verify.js)
# Both must finish well inside their time budgets on a normal laptop.
set -euo pipefail
cd "$(dirname "$0")"
npm run build --silent
npm run build:legacy --silent
node dist/verify.js
node dist/upgrade-verify.js
