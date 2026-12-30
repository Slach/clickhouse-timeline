package tui

import (
	tea "charm.land/bubbletea/v2"
	"github.com/Slach/clickhouse-timeline/pkg/tui/widgets"
)

// ScaleType represents the type of scaling to apply to heatmap values
type ScaleType string

const (
	ScaleLinear ScaleType = "linear"
	ScaleLog2   ScaleType = "log2"
	ScaleLog10  ScaleType = "log10"
)

// ScaleSelectedMsg is sent when a scale is selected
type ScaleSelectedMsg struct {
	Scale ScaleType
}

// scaleSelector is a bubbletea model for selecting scale type
type scaleSelector struct {
	list   widgets.FilteredList
	scales []ScaleType
}

func newScaleSelector(width, height int) scaleSelector {
	scales := []ScaleType{ScaleLinear, ScaleLog2, ScaleLog10}
	scaleNames := []string{
		"Linear",
		"Logarithmic (base 2)",
		"Logarithmic (base 10)",
	}

	listModel := widgets.NewFilteredList("Select Scale Type", scaleNames, width, height)

	return scaleSelector{
		list:   listModel,
		scales: scales,
	}
}

func (m scaleSelector) Init() tea.Cmd {
	return nil
}

func (m scaleSelector) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case tea.KeyPressMsg:
		switch msg.String() {
		case "enter":
			// Get selected scale
			selectedIdx := m.list.SelectedIndex()
			if selectedIdx >= 0 && selectedIdx < len(m.scales) {
				return m, func() tea.Msg {
					return ScaleSelectedMsg{Scale: m.scales[selectedIdx]}
				}
			}
		case "esc", "q":
			// Return to main - parent will handle this
			return m, nil
		}
	}

	// Delegate to list
	m.list, cmd = m.list.Update(msg)
	return m, cmd
}

func (m scaleSelector) View() tea.View {
	return tea.NewView(m.list.View())
}

// showScaleSelector displays a list of available scaling options
func (a *App) showScaleSelector() {
	// Create bubbletea scale selector
	selector := newScaleSelector(a.width, a.height)
	a.scaleHandler = selector
	a.currentPage = pageScale
}
