package widgets

import (
	"fmt"
	"image/color"
	"strings"

	"charm.land/bubbles/v2/table"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
)

// RowData is a map of column key to value, providing backward compatibility
// with the v1 bubble-table API where rows carried a Data map.
type RowData map[string]interface{}

// Row represents a table row with associated data.
// In v2, the underlying table.Row is just []string, so we maintain
// a parallel RowData map for metadata access by callers.
type Row struct {
	Data  RowData
	Style lipgloss.Style
}

// NewRow creates a new Row from a RowData map.
func NewRow(data RowData) Row {
	return Row{Data: data}
}

// WithStyle returns a copy of the Row with the given style applied.
func (r Row) WithStyle(s lipgloss.Style) Row {
	r.Style = s
	return r
}

// FilteredTable is a bubbletea model for a filterable table
type FilteredTable struct {
	table       table.Model
	filterInput textinput.Model
	filtering   bool
	title       string
	// allRows stores the full set of rows with their data maps.
	allRows []Row
	// filteredRows stores the currently displayed subset (after filtering).
	// This is needed to map cursor index back to the correct row data.
	filteredRows []Row
	headers      []string
	width        int
	height       int
	onSelect     func(selectedRow Row)
	maxCellWidth int
	showHelp     bool // Whether to show help footer
}

// NewFilteredTable creates a new filtered table
func NewFilteredTable(title string, headers []string, width, height int) FilteredTable {
	// Create columns with equal widths
	// Account for table borders: 2 for left/right borders + (n-1) for column separators
	// Also subtract some padding for safety
	borderOverhead := 2 + (len(headers) - 1) + 4
	availableWidth := width - borderOverhead
	if availableWidth < len(headers)*10 {
		availableWidth = len(headers) * 10
	}

	columns := make([]table.Column, len(headers))
	columnWidth := availableWidth / len(headers)
	if columnWidth < 10 {
		columnWidth = 10
	}

	for i, header := range headers {
		columns[i] = table.Column{Title: header, Width: columnWidth}
	}

	return createFilteredTableBubble(title, headers, columns, width, height)
}

// NewFilteredTableBubbleWithWidths creates a new filtered table with custom column widths
func NewFilteredTableBubbleWithWidths(title string, headers []string, widths []int, width, height int) FilteredTable {
	columns := make([]table.Column, len(headers))
	for i, header := range headers {
		columnWidth := widths[i]
		if columnWidth < 5 {
			columnWidth = 5
		}
		// Use header as key, capitalize for title display
		displayTitle := strings.Title(header) //nolint:staticcheck
		columns[i] = table.Column{Title: displayTitle, Width: columnWidth}
	}
	return createFilteredTableBubble(title, headers, columns, width, height)
}

// createFilteredTableBubble is a helper that creates the table with given columns
func createFilteredTableBubble(title string, headers []string, columns []table.Column, width, height int) FilteredTable {
	// Calculate visible rows for the table viewport
	// Account for: title (1 if non-empty, 0 if empty), filter input when active (2), help text (1), borders (2)
	overhead := 6
	if strings.TrimSpace(title) == "" {
		overhead = 5 // No title line if empty
	}
	visibleRows := height - overhead
	if visibleRows < 5 {
		visibleRows = 5
	}

	s := table.Styles{
		Header:   lipgloss.NewStyle().Bold(true).Padding(0, 1),
		Cell:     lipgloss.NewStyle().Padding(0, 1),
		Selected: lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("255")).Background(lipgloss.Color("62")),
	}

	t := table.New(
		table.WithColumns(columns),
		table.WithRows([]table.Row{}),
		table.WithHeight(visibleRows),
		table.WithWidth(width),
		table.WithFocused(true),
		table.WithStyles(s),
	)

	// Create filter input
	ti := textinput.New()
	ti.Placeholder = "Type to filter..."
	ti.Prompt = "/"
	ti.CharLimit = 100

	return FilteredTable{
		table:        t,
		filterInput:  ti,
		filtering:    false,
		title:        title,
		allRows:      []Row{},
		filteredRows: []Row{},
		headers:      headers,
		width:        width,
		height:       height,
		maxCellWidth: 5000, // Allow long SQL queries
		showHelp:     true, // Show help footer by default
	}
}

// SetOnSelect sets the callback when a row is selected
func (m *FilteredTable) SetOnSelect(callback func(selectedRow Row)) {
	m.onSelect = callback
}

// SetShowHelp controls whether the help footer is shown
func (m *FilteredTable) SetShowHelp(show bool) {
	m.showHelp = show
}

// SetColumns replaces the visible columns while keeping the current row set and search.
func (m *FilteredTable) SetColumns(headers []string, widths []int, selected ...int) {
	columns := make([]table.Column, len(headers))
	for i, header := range headers {
		width := 5
		if i < len(widths) && widths[i] > width {
			width = widths[i]
		}
		title := header
		if len(selected) > 0 && selected[0] == i {
			title = "▸" + header
		}
		columns[i] = table.Column{Title: title, Width: width}
	}
	m.headers = append([]string(nil), headers...)
	cursor := m.table.Cursor()
	// Bubble Table renders existing rows immediately in SetColumns. Clear rows
	// first because the old rows can have more cells than the new column set.
	m.table.SetRows(nil)
	m.table.SetColumns(columns)
	m.applyFilter(m.filterInput.Value())
	if len(m.filteredRows) > 0 && cursor >= 0 {
		m.table.SetCursor(min(cursor, len(m.filteredRows)-1))
	}
}

// SetSize updates the dimensions
func (m *FilteredTable) SetSize(width, height int) {
	m.width = width
	m.height = height

	// Calculate visible rows for the table viewport
	overhead := 6
	if strings.TrimSpace(m.title) == "" {
		overhead = 5
	}
	visibleRows := height - overhead
	if visibleRows < 5 {
		visibleRows = 5
	}

	m.table.SetWidth(width)
	m.table.SetHeight(visibleRows)
}

// SetBorderColor updates the border color of the table
func (m *FilteredTable) SetBorderColor(color color.Color) {
	s := table.Styles{
		Header:   lipgloss.NewStyle().Bold(true).Padding(0, 1).BorderForeground(color),
		Cell:     lipgloss.NewStyle().Padding(0, 1),
		Selected: lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("255")).Background(lipgloss.Color("62")).BorderForeground(color),
	}
	m.table.SetStyles(s)
}

// rowToTableRow converts a widgets.Row (with Data map) to a v2 table.Row ([]string)
// by extracting values in header order.
func (m *FilteredTable) rowToTableRow(row Row) table.Row {
	cells := make(table.Row, len(m.headers))
	for i, header := range m.headers {
		if val, ok := row.Data[header]; ok {
			cells[i] = fmt.Sprintf("%v", val)
		}
	}
	return cells
}

// rowsToTableRows converts a slice of widgets.Row to v2 table rows.
func (m *FilteredTable) rowsToTableRows(rows []Row) []table.Row {
	tableRows := make([]table.Row, len(rows))
	for i, row := range rows {
		tableRows[i] = m.rowToTableRow(row)
	}
	return tableRows
}

// AddRow adds a row to the table
func (m *FilteredTable) AddRow(rowData map[string]string) {
	// Optimize cell content and build RowData
	data := make(RowData)
	for k, v := range rowData {
		data[k] = m.optimizeText(v)
	}

	row := NewRow(data)
	m.allRows = append(m.allRows, row)
	m.filteredRows = m.allRows
	m.table.SetRows(m.rowsToTableRows(m.allRows))
}

// SetRows sets all rows at once (more efficient than AddRow for bulk operations)
func (m *FilteredTable) SetRows(rows []Row) {
	m.allRows = rows
	m.applyFilter(m.filterInput.Value())
}

// ClearRows clears all rows
func (m *FilteredTable) ClearRows() {
	m.allRows = []Row{}
	m.filteredRows = []Row{}
	m.table.SetRows([]table.Row{})
}

// Init implements tea.Model
func (m FilteredTable) Init() tea.Cmd {
	return nil
}

// Update implements tea.Model
func (m FilteredTable) Update(msg tea.Msg) (FilteredTable, tea.Cmd) {
	var cmd tea.Cmd
	var cmds []tea.Cmd

	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.SetSize(msg.Width, msg.Height)
		return m, nil

	case tea.KeyPressMsg:
		if m.filtering {
			switch msg.String() {
			case "esc":
				// Cancel filtering
				m.filtering = false
				m.filterInput.SetValue("")
				m.filterInput.Blur()
				m.applyFilter("")
				// Refocus table
				m.table.Focus()
				return m, nil

			case "enter":
				// Apply filter and exit filter mode
				m.filtering = false
				m.filterInput.Blur()
				// Refocus table so user can navigate
				m.table.Focus()
				return m, nil

			default:
				// Update filter input
				m.filterInput, cmd = m.filterInput.Update(msg)
				cmds = append(cmds, cmd)
				// Apply filter as user types
				m.applyFilter(m.filterInput.Value())
				return m, tea.Batch(cmds...)
			}
		} else {
			// Normal table navigation
			switch msg.String() {
			case "/":
				// Enter filter mode (unfocus table first)
				m.filtering = true
				m.table.Blur()
				m.filterInput.Focus()
				return m, nil

			case "enter":
				// Select current row
				if m.onSelect != nil {
					highlighted := m.highlightedRow()
					if highlighted.Data != nil {
						m.onSelect(highlighted)
					}
				}
				return m, nil

			case "esc", "q":
				// Propagate up (will be handled by parent)
				return m, nil

			default:
				// Delegate to table
				m.table, cmd = m.table.Update(msg)
				cmds = append(cmds, cmd)
			}
		}
	}

	return m, tea.Batch(cmds...)
}

// View implements tea.Model
func (m FilteredTable) View() string {
	titleStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("white"))
	title := titleStyle.Render(m.title)

	if m.filterInput.Value() != "" {
		filterStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("cyan"))
		title += " " + filterStyle.Render("/"+m.filterInput.Value())
	}

	if m.filtering {
		// Show filter input
		filterView := lipgloss.NewStyle().
			BorderStyle(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("62")).
			Padding(0, 1).
			Width(m.width - 4).
			Render(m.filterInput.View())

		return lipgloss.JoinVertical(lipgloss.Left, title, filterView, m.table.View())
	}

	// Conditionally add help text footer with pagination info
	var result string
	if m.showHelp {
		helpStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))

		visibleRows := len(m.filteredRows)

		helpText := helpStyle.Render("↑↓: Scroll | PgUp/PgDn: Fast scroll | /: Filter | Enter: Select | ESC: Back")

		// Add row count info
		infoStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
		rowInfo := infoStyle.Render(fmt.Sprintf("  [Total rows: %d]", visibleRows))

		footer := helpText + rowInfo

		if strings.TrimSpace(m.title) == "" {
			result = lipgloss.JoinVertical(lipgloss.Left, m.table.View(), footer)
		} else {
			result = lipgloss.JoinVertical(lipgloss.Left, title, m.table.View(), footer)
		}
	} else {
		if strings.TrimSpace(m.title) == "" {
			result = m.table.View()
		} else {
			result = lipgloss.JoinVertical(lipgloss.Left, title, m.table.View())
		}
	}

	// Pad result to fill the full height so there's no empty space at the bottom
	actualLines := strings.Count(result, "\n") + 1
	if actualLines < m.height {
		result += strings.Repeat("\n", m.height-actualLines)
	}

	return result
}

// applyFilter filters the table based on the filter text
func (m *FilteredTable) applyFilter(filter string) {
	if filter == "" {
		// Reset to all rows
		m.filteredRows = m.allRows
		m.table.SetRows(m.rowsToTableRows(m.allRows))
		if len(m.allRows) > 0 && m.table.Cursor() < 0 {
			m.table.SetCursor(0)
		}
		return
	}

	// Filter rows
	filterLower := strings.ToLower(filter)
	var filtered []Row
	for _, row := range m.allRows {
		match := false
		for _, header := range m.headers {
			if cellValue, ok := row.Data[header]; ok {
				if str, ok := cellValue.(string); ok {
					if strings.Contains(strings.ToLower(str), filterLower) {
						match = true
						break
					}
				}
			}
		}
		if match {
			filtered = append(filtered, row)
		}
	}

	m.filteredRows = filtered
	m.table.SetRows(m.rowsToTableRows(filtered))
	if len(filtered) > 0 && m.table.Cursor() < 0 {
		m.table.SetCursor(0)
	}
}

// optimizeText truncates text to prevent excessive processing
func (m *FilteredTable) optimizeText(text string) string {
	if len(text) > m.maxCellWidth {
		return text[:m.maxCellWidth-3] + "..."
	}
	return text
}

// highlightedRow returns the currently highlighted row as a widgets.Row with Data map.
func (m FilteredTable) highlightedRow() Row {
	idx := m.table.Cursor()
	if idx >= 0 && idx < len(m.filteredRows) {
		return m.filteredRows[idx]
	}
	return Row{}
}

// HighlightedRow returns the currently highlighted row
func (m FilteredTable) HighlightedRow() Row {
	return m.highlightedRow()
}

// SelectedRows returns all selected rows (if multi-select is enabled).
// In v2, table does not have built-in multi-select, so this returns
// a single-element slice with the highlighted row if one exists.
func (m FilteredTable) SelectedRows() []Row {
	row := m.highlightedRow()
	if row.Data != nil {
		return []Row{row}
	}
	return nil
}

// GetRowCount returns the number of visible rows (after filtering)
func (m FilteredTable) GetRowCount() int {
	return len(m.filteredRows)
}

// IsFiltering returns true if the table is currently in filter mode
func (m FilteredTable) IsFiltering() bool {
	return m.filtering
}
