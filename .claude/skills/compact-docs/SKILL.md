---
name: compact-docs
description: Check the size of the arquebus feature docs and, when they pass the threshold (or when forced), merge them into docs/OVERVIEW.md with the doc-compactor agent.
argument-hint: "[force]"
---

# Compact the feature docs

Arguments: $ARGUMENTS

1. Run `scripts/docs-check.sh`.
2. If the last line is `OK` and the arguments do not contain `force`, report the counts and stop.
3. Otherwise launch the **doc-compactor** agent.
4. When it returns, run `scripts/docs-check.sh` again and confirm it prints `OK`, and that
   `docs/OVERVIEW.md` has the new "Last compacted feature" number.
5. Report: features merged, new OVERVIEW.md word count. Do not commit unless the user asks.
