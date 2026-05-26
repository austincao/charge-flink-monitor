#!/usr/bin/env bash
# Quick pre-push secret & hygiene scan for charge-flink-monitor
set -euo pipefail
cd "$(dirname "$0")/.."

echo "==> Checking for .env files..."
if [[ -f .env ]]; then
  echo "FAIL: .env exists — remove or ensure it is not staged"
  exit 1
fi
echo "OK"

echo "==> Scanning for common secret patterns..."
if rg -i '(ghp_[a-zA-Z0-9]{20,}|gho_[a-zA-Z0-9]{20,}|sk-[a-zA-Z0-9]{20,}|AKIA[0-9A-Z]{16}|BEGIN (RSA |OPENSSH )?PRIVATE)' \
  --glob '!.git' --glob '!docs/SECURITY-AUDIT.md' -q .; then
  echo "FAIL: possible secret found (see rg output above)"
  rg -i '(ghp_[a-zA-Z0-9]{20,}|gho_[a-zA-Z0-9]{20,}|sk-[a-zA-Z0-9]{20,}|AKIA[0-9A-Z]{16}|BEGIN (RSA |OPENSSH )?PRIVATE)' \
    --glob '!.git' --glob '!docs/SECURITY-AUDIT.md' . || true
  exit 1
fi
echo "OK"

echo "==> Verifying gitignore rules..."
for path in .env flink-checkpoints .playwright-mcp; do
  if git check-ignore -q "$path" 2>/dev/null || grep -q "^${path%/}/\|^${path}$" .gitignore 2>/dev/null; then
    echo "  ignore: $path"
  else
    echo "WARN: $path not in .gitignore"
  fi
done

echo "==> All checks passed"
