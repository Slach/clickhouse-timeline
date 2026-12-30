# FormatReadable boundary fix

## Context

The previous table explorer stage passed focused TUI checks but `go test ./...` exposed three failing assertions in `pkg/utils/format_readable_test.go`. `FormatReadable` is active code: the TUI scale and EXPLAIN view use it. Negative values never enter the magnitude branches, and values just below a unit threshold round to an impossible `1000.0K` or `1000.0M` label.

This is a follow-up to `docs/plans/2026-12-29-234807/plan-clickhouse-table-explorer.md`. The current tests specify the intended behavior for negative magnitudes and threshold labels; keep those assertions.

## Execution

1. Confirm all production call sites and reproduce the three failures with `go test ./pkg/utils`.
2. Extend regression coverage for negative million/billion magnitudes and a nearby below-threshold value that should still round normally.
3. Select the suffix using the absolute magnitude while preserving the original sign.
4. For a scaled value below the next unit, cap only a rounded label that would otherwise reach `1000` at the requested precision. Keep ordinary rounding for other values, including the existing zero-decimal `1.5G -> 2G` case. Preserve the existing one-decimal formatting of unscaled values.
5. Run `gofmt` only on changed Go files, then run focused tests, the full suite, `go vet ./...`, `go build ./...`, and `git diff --check`.
6. Perform the required simplification review and record verification in the corresponding checklist.

## Scope

Change `pkg/utils/format_readable.go` and its tests. Do not change unrelated TUI behavior or the user's preexisting `.gitignore` edit.
