#!/usr/bin/env bash
# Decides whether docs/features/ should be compacted into docs/OVERVIEW.md.
# Prints the counts and a final line: "COMPACT" or "OK".
# Thresholds can be overridden: DOCS_MAX_FILES=8 DOCS_MAX_WORDS=4000 scripts/docs-check.sh
set -euo pipefail

cd "$(dirname "$0")/.."

max_files="${DOCS_MAX_FILES:-8}"
max_words="${DOCS_MAX_WORDS:-4000}"

shopt -s nullglob
docs=(docs/features/[0-9]*.md)
files=${#docs[@]}
words=0
if (( files > 0 )); then
  words=$(cat "${docs[@]}" | wc -w)
fi

echo "feature docs: ${files} (max ${max_files})"
echo "feature words: ${words} (max ${max_words})"

if (( files > max_files || words > max_words )); then
  echo "COMPACT"
else
  echo "OK"
fi
