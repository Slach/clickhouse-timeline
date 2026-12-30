# ClickHouse table explorer in the logs screen

## Context

The existing `:logs` screen assumes every selected table has a timestamp and message column. It renders only those two columns and scans their values into fixed Go types. This prevents inspection of ordinary ClickHouse tables and can fail on nullable or complex values. Datapuppy (local clone at `~/src/github.com/mdijkstra-oss/datapuppy`, revision `af60968`) demonstrates a field-oriented table with horizontal column navigation, row detail, filtering, and sorting. The source input remains ClickHouse tables; JSON log parsing is outside this task.

## Execution

1. Preserve the existing command and database/table selection. Make message, time, date, millisecond-time, and level optional. Require a database, table, and positive page size. Clear stale field choices when the selected table changes.
2. Read the selected table schema and display actual ClickHouse columns in schema order. Fit a subset of columns within the terminal; left/right keys reveal the rest. Keep the existing in-page search and SQL filter builder.
3. Scan every row into flexible values, retaining row identity by its page index. Render a detail view with every column and support filtering from the selected detail field. Format null, byte strings, and compound values legibly.
4. Build safe queries for arbitrary table and column names. Apply time-range predicates and overview only when a time field was selected. Support server-side sort by a selected column, with pagination; validate sort fields against the known schema.
5. Fix errors uncovered in the old screen: invalid empty `ORDER BY`, unescaped identifiers, stale configuration on table change, failed scan for nullable fields, ambiguous duplicate-row detail selection, and missing `rows.Err` checks.
6. Add regression tests for configuration, dynamic columns, row identity, formatting, and query construction. Run focused tests, full Go tests, vet, and build.

## Implementation notes

- Reuse the existing Bubble Tea `FilteredTable` and ClickHouse client. Add no dependencies.
- Keep the existing log-specific overview available when both time and level fields are configured; hide it for generic tables.
- Keep the patch within the logs screen, its widget, tests, and command help.
- After edits, run the repository's available simplification workflow if installed, then execute the matching checklist.
