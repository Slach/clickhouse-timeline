# Gokage cleanup plan

## Context and goal

The Go module currently passes `go test ./...` but `gokage 0.7.0 check . --format json` reports 65 findings: 39 write-only-field, 11 mock-only-test, 6 unwired-code, 4 repeated-logic, 2 stdlib-reimplementation, 2 unset-field, and 1 silent-error. The working tree already contains user changes, including a substantial edit to `pkg/tui/logs_panel_handler.go`; preserve those changes. The goal is an exit-0 default gokage check with no findings while retaining working application behavior and meaningful tests. Do not add a baseline, disable rules, or introduce dependencies.

## Execution

1. Save the initial JSON report outside the repository and record the passing baseline test run. Inspect each finding's evidence, proposed fix, and legitimacy condition against the current code. Check for string, reflection, and cross-platform uses before deleting declarations.
2. Split work by file ownership to keep edits independent: logs viewer and its tests; audit/date-range/explain/connect handlers; other TUI handlers and state; remaining widgets/expert/tools and standalone test files. Preserve all pre-existing edits in each file.
3. Before a behavior-changing cleanup with weak coverage, add or adapt a regression test against the production path and run it. For inert fields and proven unreachable code, remove the dead state and its assignments/callers. Replace repeated code with an existing helper or a small local helper only when semantics remain equal. Replace stdlib reimplementations directly. Repair the audit loop's error check without concealing an error.
4. For mock-only tests, replace local reimplementations with assertions against production functions or delete tests that no longer cover production behavior. Avoid fake production calls added solely to satisfy the linter.
5. After each file group, format touched Go files, run targeted tests, and inspect diffs for accidental loss of existing changes. Integrate file groups, run `go test ./...`, `go vet ./...`, and `gokage check . --format json`; iterate on new findings. Run a separate simplification review and then execute the checklist.

## Verification and stop condition

Success requires all tests to pass, `go vet` to pass, gokage exit 0 with count 0, and no unintended changes outside scoped files and this plan. If a real use or test proves a finding incorrect, retain behavior and add a specific suppression reason only after verifying the linter evidence; report it. Stop short of broad public API changes requiring a separate design decision.
