#!/usr/bin/env bash
# One-command local verification. Builds TypeScript and runs the deterministic
# end-to-end scenario; must finish well inside 80 seconds on a normal laptop.
set -euo pipefail
cd "$(dirname "$0")"
npm run build --silent
exec node dist/verify.js
