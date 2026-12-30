package widgets

import "testing"

func TestFilteredTableKeepsSearchAcrossColumnAndRowUpdates(t *testing.T) {
	table := NewFilteredTableBubbleWithWidths("", []string{"name"}, []int{20}, 60, 15)
	table.SetRows([]Row{
		NewRow(RowData{"name": "alpha", "detail": "first"}),
		NewRow(RowData{"name": "beta", "detail": "second"}),
	})
	if table.HighlightedRow().Data["name"] != "alpha" {
		t.Fatal("first loaded row was not selected")
	}
	table.filterInput.SetValue("second")
	table.SetColumns([]string{"detail"}, []int{20}, 0)
	if table.GetRowCount() != 1 || table.HighlightedRow().Data["name"] != "beta" {
		t.Fatal("column change lost the active search")
	}
	table.SetRows([]Row{
		NewRow(RowData{"name": "gamma", "detail": "second page"}),
		NewRow(RowData{"name": "delta", "detail": "other"}),
	})
	if table.GetRowCount() != 1 || table.HighlightedRow().Data["name"] != "gamma" {
		t.Fatal("row refresh lost the active search")
	}
}

func TestFilteredTableCanShrinkVisibleColumns(t *testing.T) {
	columns := []string{"a", "b", "c", "d", "e", "f"}
	table := NewFilteredTableBubbleWithWidths("", columns, []int{12, 12, 12, 12, 12, 12}, 100, 15)
	table.SetRows([]Row{
		NewRow(RowData{"a": "first", "b": "b", "c": "c", "d": "d", "e": "e", "f": "f"}),
		NewRow(RowData{"a": "second", "b": "b", "c": "c", "d": "d", "e": "e", "f": "f"}),
	})
	table.table.SetCursor(1)
	table.SetColumns(columns[1:], []int{12, 12, 12, 12, 12}, 4)
	if got := table.HighlightedRow().Data["a"]; got != "second" {
		t.Fatalf("cursor moved during horizontal scroll: %v", got)
	}
}
