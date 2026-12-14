#!/usr/bin/env bash
set -euo pipefail

ROOT="$(git rev-parse --show-toplevel)"
PATTERN='immutable|tamper-proof|tamperproof'
fail=0

while IFS= read -r -d '' file; do
  path="$ROOT/$file"
  [[ -f "$path" ]] || continue
  [[ "$file" == "llm-governor/scripts/docs-check.sh" || "$file" == "scripts/docs-check.sh" ]] && continue
  if [[ "$file" == *"docs/decisions/audit-ledger.md" ]]; then
    hits="$(
      awk '
        /^## Threat model and limits$/ { skip=1; next }
        skip && /^## / { skip=0 }
        !skip { print FNR ":" $0 }
      ' "$path" | grep -Ei "$PATTERN" || true
    )"
    if [[ -n "$hits" ]]; then
      while IFS= read -r hit; do
        echo "$file:${hit%%:*}: ${hit#*:}" >&2
      done <<< "$hits"
      fail=1
    fi
  else
    hits="$(grep -nI -i -E "$PATTERN" "$path" || true)"
    if [[ -n "$hits" ]]; then
      while IFS= read -r hit; do
        echo "$file:${hit%%:*}: ${hit#*:}" >&2
      done <<< "$hits"
      fail=1
    fi
  fi
done < <(git -C "$ROOT" ls-files -z)

if [[ "$fail" -ne 0 ]]; then
  echo "docs-check: forbidden wording found (use tamper-evident)" >&2
  exit 1
fi
echo "docs-check: ok"
