---
name: dev
description: Run the arquebus development loop (plan → implement → verify + review → fix until clean) for a new feature or a bug fix. Use for every feature or debug request in this repo.
argument-hint: <feature or bug description>
---

# arquebus development loop

Request: $ARGUMENTS

Run these phases in order. You (the main session) orchestrate; the subagents do the work.

## 1. Plan

1. Launch the **planner** agent with the request. It reads `docs/OVERVIEW.md` and `docs/features/*`
   first to learn the current state, instead of the whole codebase.
2. When it returns, ask the user (AskUserQuestion) **every** open question and get approval for **every**
   package under "Packages to install". Do not answer them yourself.
3. If any answer changes the plan, send the answers back to the planner to revise the plan. Repeat until
   there are no open questions.
4. Show the user the plan path and a short summary. Get approval before implementing.

## 2. Implement

1. Read the plan's task waves.
2. For each wave, launch one **implementer** per task **in parallel** (a single message with several Agent
   calls). Give each: the plan path and its task ID.
3. Wait for the whole wave to finish before starting the next wave (sync point).
4. If an implementer reports a blocker or a plan problem, stop and resolve it with the user/planner first.

No unit or integration tests. QE handles them in a later phase.

## 3. Check

Launch **verifier** and **reviewer** **in parallel** (one message, two Agent calls). Give both the plan
path and the list of changed files.

## 4. Fix loop

- Both return `VERDICT: PASS` → go to 5. Docs are written only after both pass, never on a failing round.
- Otherwise, merge both finding lists. Group findings by file so no two implementers own the same file.
  Launch implementers (in parallel where files are disjoint) with the plan path and their findings.
  Then go back to 3.
- If the same finding comes back three rounds in a row, or the Verifier and Reviewer contradict each
  other, stop and ask the user how to resolve it.

## 5. Document

Launch the **documenter** agent with the plan path and the list of changed files. It writes
`docs/features/NNNN-<slug>.md`: the purpose of the feature and how it was built. Read the result and
check it describes what was actually built.

## 6. Compact docs if needed

Run `scripts/docs-check.sh`. If the last line is `COMPACT`, launch the **doc-compactor** agent to merge
`docs/features/*` into `docs/OVERVIEW.md`, then run the script again and confirm it prints `OK`.

## 7. Done

Report to the user: what was built, files changed, that Verifier and Reviewer both passed, the feature
doc path, and whether the docs were compacted. Do not commit unless the user asks.
