package tui

import (
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/Slach/clickhouse-timeline/pkg/client"
	"github.com/Slach/clickhouse-timeline/pkg/models"
	"github.com/Slach/clickhouse-timeline/pkg/types"
)

func TestTableConfigNeedsOnlyDatabaseAndTable(t *testing.T) {
	app := &App{state: &models.AppState{}}
	form := newLogsConfigForm(app, nil)
	form.dbDropdown.SetValue("default")
	form.tableDropdown.SetValue("plain_table")
	cmd := form.submit()
	if cmd == nil {
		t.Fatalf("database and table should be sufficient: %v", form.err)
	}
	got := cmd().(LogsConfigMsg).Config
	if got.TimeField != "" || got.MessageField != "" || got.LevelField != "" {
		t.Fatalf("optional log fields were selected: %+v", got)
	}
}

func TestLogsCommandDoesNotRequireCluster(t *testing.T) {
	app := &App{state: &models.AppState{ClickHouse: &client.Client{}}, width: 100, height: 30}
	if cmd := app.executeCommand(CmdLogs); cmd == nil || app.currentPage != pageLogs {
		t.Fatalf(":logs was blocked without a cluster: page=%s message=%q", app.currentPage, app.mainMessage)
	}
}

func TestCLIChangingTableDropsSavedLogFields(t *testing.T) {
	app := &App{state: &models.AppState{CLI: &types.CLI{LogsParams: types.LogsParams{Database: "db", Table: "new_table"}}}}
	previous := &LogConfig{Database: "db", Table: "old_table", MessageField: "old_message", TimeField: "old_time", LevelField: "old_level", WindowSize: 25}
	form := newLogsConfigForm(app, previous)
	if form.config.Table != "new_table" || form.config.TimeField != "" || form.config.MessageField != "" || form.config.LevelField != "" {
		t.Fatalf("stale fields survived table change: %+v", form.config)
	}
}

func TestTableQueryWithoutLogFields(t *testing.T) {
	config := LogConfig{Database: "odd`db", Table: "any`table", WindowSize: 25}
	query, args := buildTableQuery(config, 50, nil, time.Time{}, time.Time{})
	want := "SELECT * FROM `odd\\`db`.`any\\`table` LIMIT 25 OFFSET 50"
	if query != want || len(args) != 0 {
		t.Fatalf("query = %q, args = %v; want %q", query, args, want)
	}
}

func TestIdentifierEscapesBackslashAndBacktick(t *testing.T) {
	if got, want := quoteCHIdentifier("a\\b`c"), "`a\\\\b\\`c`"; got != want {
		t.Fatalf("quoted identifier = %q, want %q", got, want)
	}
}

func TestTableQuerySortAndOptionalTime(t *testing.T) {
	from := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	to := from.Add(time.Hour)
	config := LogConfig{Database: "db", Table: "t", TimeField: "when`ever", SortField: "value", SortDesc: true, AllFields: []string{"when`ever", "value"}, WindowSize: 10}
	query, args := buildTableQuery(config, 0, NewFilterCondition("value", ">", "5"), from, to)
	if !strings.Contains(query, "`when\\`ever` >= ? AND `when\\`ever` <= ?") || !strings.Contains(query, "`value` > ?") || !strings.Contains(query, "ORDER BY `value` DESC LIMIT 10 OFFSET 0") {
		t.Fatalf("unexpected query: %s", query)
	}
	if len(args) != 3 || args[0] != from || args[1] != to || args[2] != "5" {
		t.Fatalf("unexpected args: %#v", args)
	}
}

func TestFilterRejectsUnexpectedOperator(t *testing.T) {
	query, args := buildTableQuery(LogConfig{Database: "db", Table: "t", WindowSize: 10}, 0,
		NewFilterCondition("name", "= ? OR 1=1 --", "x"), time.Time{}, time.Time{})
	if strings.Contains(query, "OR 1=1") || !strings.Contains(query, "WHERE 0") || len(args) != 0 {
		t.Fatalf("unsafe filter query: %q, args: %v", query, args)
	}
}

func TestTableColumnsAndDuplicateRowDetails(t *testing.T) {
	m := newLogsViewer(LogConfig{Database: "db", Table: "t", WindowSize: 10}, 45, 20)
	m.overviewMode = false
	columns := []string{"name", "count", "detail", "extra"}
	entries := []LogEntry{
		{Values: map[string]interface{}{"name": "same", "count": int64(1), "detail": "first", "extra": nil}},
		{Values: map[string]interface{}{"name": "same", "count": int64(1), "detail": "second", "extra": []byte("bytes")}},
	}
	m.Update(LogsDataMsg{Columns: columns, Entries: entries, TotalRows: 2})
	if m.table.GetRowCount() != 2 || m.visibleColumnCount >= len(columns) {
		t.Fatalf("columns or rows not laid out: visible=%d rows=%d", m.visibleColumnCount, m.table.GetRowCount())
	}
	m.Update(tea.KeyPressMsg{Code: tea.KeyRight})
	m.Update(tea.KeyPressMsg{Code: tea.KeyRight})
	m.Update(tea.KeyPressMsg{Code: tea.KeyRight})
	if m.selectedColumn != 3 || m.firstColumn == 0 {
		t.Fatalf("right navigation did not reveal last column: selected=%d first=%d", m.selectedColumn, m.firstColumn)
	}
	m.Update(tea.KeyPressMsg{Code: tea.KeyDown})
	if row := m.table.HighlightedRow(); row.Data["_row_index"] != 1 {
		t.Fatalf("down selected row %v", row.Data["_row_index"])
	}
	m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	if !m.showDetails || m.selectedEntry.Values["detail"] != "second" || !strings.Contains(m.View().Content, "bytes") {
		t.Fatalf("wrong detail row selected: %+v", m.selectedEntry.Values)
	}
}

func TestTableDetailNullFilter(t *testing.T) {
	m := newLogsViewer(LogConfig{WindowSize: 10}, 80, 20)
	m.selectedEntry = LogEntry{Values: map[string]interface{}{"nullable": nil}}
	m.detailsFieldNames = []string{"nullable"}
	m.showDetails = true
	m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	if m.showDetails || !m.showFilterForm || m.rootFilter.Children[0].Operator != "IS NULL" {
		t.Fatalf("null filter not created: %+v", m.rootFilter.Children)
	}
}

func TestWideTableShowsDetailsBesideRows(t *testing.T) {
	m := newLogsViewer(LogConfig{Database: "db", Table: "t", WindowSize: 10}, 120, 24)
	m.Update(LogsDataMsg{Columns: []string{"id", "note"}, Entries: []LogEntry{{Values: map[string]interface{}{"id": int64(7), "note": "full note"}}}, TotalRows: 1})
	m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	view := m.View().Content
	if !strings.Contains(view, "│") || !strings.Contains(view, "row details") || !strings.Contains(view, "full note") {
		t.Fatalf("detail panel missing: %q", view)
	}
	m.Update(tea.KeyPressMsg{Code: tea.KeyEscape})
	if m.showDetails || m.tableDisplayWidth() != 120 {
		t.Fatal("details did not close cleanly")
	}
}

func TestTableCellSanitizesControlSequences(t *testing.T) {
	got := tableCellText([]byte("one\n\x1b[31mtwo\x1b[0m"))
	if got != "one two" {
		t.Fatalf("cell = %q", got)
	}
}

func TestFilterModalFitsTerminal(t *testing.T) {
	m := newLogsViewer(LogConfig{Database: "db", Table: "t", WindowSize: 10}, 80, 24)
	m.loading = false
	m.showFilterForm = true
	view := m.View().Content
	if !strings.Contains(view, "Filters") || strings.Count(view, "\n")+1 > m.height {
		t.Fatalf("filter modal does not fit: lines=%d height=%d", strings.Count(view, "\n")+1, m.height)
	}
}
