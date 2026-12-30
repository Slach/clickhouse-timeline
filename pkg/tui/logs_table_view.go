package tui

import (
	"fmt"
	"reflect"
	"strings"
	"time"
	"unicode"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
)

// handleTableDetailsKey navigates the actual columns returned by ClickHouse.
func (m *logsViewer) handleTableDetailsKey(msg tea.KeyPressMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc", "q", "left":
		m.closeTableDetails()
	case "up", "k":
		m.detailsSelectedIdx = max(0, m.detailsSelectedIdx-1)
	case "down", "j":
		m.detailsSelectedIdx = min(len(m.detailsFieldNames)-1, m.detailsSelectedIdx+1)
	case "pgup":
		m.detailsSelectedIdx = max(0, m.detailsSelectedIdx-max(1, m.detailsViewport.Height()/2))
	case "pgdown":
		m.detailsSelectedIdx = min(len(m.detailsFieldNames)-1, m.detailsSelectedIdx+max(1, m.detailsViewport.Height()/2))
	case "enter":
		if m.detailsSelectedIdx < 0 || m.detailsSelectedIdx >= len(m.detailsFieldNames) {
			return m, nil
		}
		name := m.detailsFieldNames[m.detailsSelectedIdx]
		value := m.selectedEntry.Values[name]
		if value == nil {
			m.addConditionToSelected(name, "IS NULL", "")
		} else {
			text, ok := tableScalarFilterValue(value)
			if !ok {
				return m, nil
			}
			m.addConditionToSelected(name, "=", text)
		}
		m.closeTableDetails()
		m.showFilterForm = true
		m.recalculateTableHeight()
	}
	return m, nil
}

func (m *logsViewer) closeTableDetails() {
	m.showDetails = false
	m.table.SetSize(m.width, m.tableHeight)
	m.refreshTableColumns()
}

func tableScalarFilterValue(value interface{}) (string, bool) {
	if value == nil {
		return "", false
	}
	if stamp, ok := value.(time.Time); ok {
		return stamp.Format("2006-01-02 15:04:05.000"), true
	}
	if _, ok := value.([]byte); ok {
		return formatFieldValue(value), true
	}
	switch reflect.TypeOf(value).Kind() {
	case reflect.Slice, reflect.Array, reflect.Map, reflect.Struct:
		return "", false
	default:
		return formatFieldValue(value), true
	}
}

func tableCellText(value interface{}) string {
	text := ansi.Strip(formatFieldValue(value))
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, text)
	runes := []rune(text)
	if len(runes) > 300 {
		return string(runes[:299]) + "…"
	}
	return text
}

func tableDetailText(value interface{}) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return ' '
		}
		return r
	}, ansi.Strip(formatFieldValue(value)))
}

func (m *logsViewer) renderTableDetails() string {
	var content strings.Builder
	selectedLine := 0
	line := 0
	for i, name := range m.detailsFieldNames {
		if i == m.detailsSelectedIdx {
			selectedLine = line
			content.WriteString("▶ ")
		} else {
			content.WriteString("  ")
		}
		content.WriteString(name)
		content.WriteString(": ")
		value := wrapText(tableDetailText(m.selectedEntry.Values[name]), max(10, m.width-len(name)-5))
		content.WriteString(value)
		content.WriteString("\n")
		line += strings.Count(value, "\n") + 1
	}
	m.detailsViewport.SetContent(content.String())
	if selectedLine < m.detailsViewport.YOffset() {
		m.detailsViewport.SetYOffset(selectedLine)
	} else if selectedLine >= m.detailsViewport.YOffset()+m.detailsViewport.Height() {
		m.detailsViewport.SetYOffset(selectedLine - m.detailsViewport.Height() + 1)
	}
	title := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("6")).Render(fmt.Sprintf("%s.%s — row details", m.config.Database, m.config.Table))
	help := lipgloss.NewStyle().Foreground(lipgloss.Color("8")).Render("↑↓: Fields | PgUp/PgDn: Scroll | Enter: Filter by value | Esc: Table")
	return lipgloss.JoinVertical(lipgloss.Left, title, m.detailsViewport.View(), help)
}
