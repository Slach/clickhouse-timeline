# FormatReadable boundary verification

## Implemented result

`FormatReadable` now selects K/M/G by absolute magnitude while preserving the sign. K/M labels just below the next unit are capped at the largest value displayable with the selected precision. Existing rounding for other values and base-unit formatting remain unchanged.

## Checks

- [x] Negative values use suffixes according to absolute magnitude and retain the minus sign.
- [x] Below-threshold million and billion labels stay below `1000` in the lower unit.
- [x] Other rounding and existing base-unit formatting stay consistent with current tests.
- [x] `go test ./pkg/utils` passes.
- [x] `go test ./...`, `go vet ./...`, and `go build ./...` pass.
- [x] `git -c core.whitespace=cr-at-eol diff --check` passes. Manual simplification review found the single switch and single formatting path appropriate; the `/simplify` skill is not installed.
