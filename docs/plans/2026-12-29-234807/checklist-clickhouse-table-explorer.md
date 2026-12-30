# ClickHouse table explorer verification

## Implemented result

`:logs` opens ClickHouse tables without requiring log-specific fields. The viewer displays the returned schema as a horizontally navigable table, opens row details (beside the table on wide terminals), searches and filters values, sorts by the selected column, and pages through results. Timestamp and level fields are opt-in for the timeline overview. The old duplicate-row matching and fixed-type scanning paths were removed. The Datapuppy source clone remains separate; no dependency or JSON log reader was added.

## Verification

- [x] Datapuppy clone exists at `~/src/github.com/mdijkstra-oss/datapuppy` (`af60968`).
- [x] Unit tests confirm database/table-only configuration, clearing stale fields after a CLI table change, and a query with no log-specific fields.
- [x] Unit tests confirm schema columns, horizontal navigation, and the wide detail panel.
- [x] Unit tests confirm duplicate-row identity, null detail filtering, and sanitized cell text.
- [x] The existing `/` search remains in the table widget; new column/row updates preserve the active search.
- [x] Unit tests confirm optional time predicates, selected-column sorting, escaped backslashes/backticks in identifiers, and rejected unknown operators.
- [x] The overview is enabled only when both time and level fields were chosen.
- [x] `go test ./pkg/tui ./pkg/tui/widgets`, `go vet ./...`, and `go build ./...` passed. The follow-up `docs/plans/2026-12-30-001912/plan-format-readable-boundaries.md` fixed the three `FormatReadable` failures; `go test ./...` now passes.
- [x] Live TUI smoke test through the existing `~/.clickhouse-timeline/clickhouse-timeline.yml` cloud connection: `system.tables` loaded 43 columns and 20 rows; row details, horizontal navigation, sorting, and the second page worked.
- [x] The 80×24 filter modal was fully visible; applying `name = COLUMNS` returned two rows. The live run exposed and verified fixes for the cluster prerequisite and a table-widget panic when visible columns shrink.

The requested `/simplify` skill was not installed. A manual simplification pass removed fixed-field details, automatic log field selection, and the redundant secondary row-value map before final validation.
