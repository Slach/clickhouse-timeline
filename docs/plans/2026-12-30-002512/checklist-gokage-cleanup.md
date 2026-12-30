# Gokage cleanup checklist

## Implementation summary

Complete the cleanup described in `plan-gokage-cleanup.md`: remove unused state and code, consolidate repeated logic, use standard library equivalents, repair the missed error, and make tests exercise production paths. Record the actual result and any justified suppressions in the final report.

## Verification

- [ ] Confirm initial `go test ./...` passed and the initial gokage report counted 65 findings in seven rules.
- [ ] Inspect the final diff against the pre-existing dirty working tree; preserve unrelated user edits.
- [ ] Check that any deleted declaration has no production, reflection, string, or relevant alternate-build consumer.
- [ ] Check that changed tests assert production behavior and no linter-only calls or dummy reads were added.
- [ ] Run `gofmt` on changed Go files and verify `git diff --check`.
- [ ] Run targeted tests for changed packages and `go test ./...`.
- [ ] Run `go vet ./...`.
- [ ] Run `gokage check . --format json`; require exit 0 and count 0, or document each remaining finding and exact blocker.
- [ ] Perform an independent simplification review, then rerun the relevant checks after any review changes.
