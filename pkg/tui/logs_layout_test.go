package tui

import (
	"testing"

	tea "charm.land/bubbletea/v2"
)

// TestLogsTableHeightCalculation verifies proper table height calculation
func TestLogsTableHeightCalculation(t *testing.T) {
	testCases := []struct {
		name                string
		screenHeight        int
		overviewMode        bool
		expectedTableHeight int
		description         string
	}{
		{
			name:                "standard_height_40_with_overview",
			screenHeight:        40,
			overviewMode:        true,
			expectedTableHeight: 31, // 40 - 9 (title + overview) = 31
			description:         "Standard terminal with overview visible",
		},
		{
			name:                "standard_height_40_no_overview",
			screenHeight:        40,
			overviewMode:        false,
			expectedTableHeight: 39, // 40 - 1 (title only) = 39
			description:         "Standard terminal with overview hidden",
		},
		{
			name:                "tall_height_60_with_overview",
			screenHeight:        60,
			overviewMode:        true,
			expectedTableHeight: 51, // 60 - 9 = 51
			description:         "Tall terminal with overview",
		},
		{
			name:                "tall_height_60_no_overview",
			screenHeight:        60,
			overviewMode:        false,
			expectedTableHeight: 59, // 60 - 1 = 59
			description:         "Tall terminal without overview",
		},
		{
			name:                "short_height_20_with_overview",
			screenHeight:        20,
			overviewMode:        true,
			expectedTableHeight: 11, // 20 - 9 = 11
			description:         "Short terminal with overview",
		},
		{
			name:                "short_height_20_no_overview",
			screenHeight:        20,
			overviewMode:        false,
			expectedTableHeight: 19, // 20 - 1 = 19
			description:         "Short terminal without overview",
		},
		{
			name:                "minimum_height_15_with_overview",
			screenHeight:        15,
			overviewMode:        true,
			expectedTableHeight: 6, // 15 - 9 = 6
			description:         "Very short terminal with overview",
		},
		{
			name:                "minimum_height_6_no_overview",
			screenHeight:        6,
			overviewMode:        false,
			expectedTableHeight: 5, // 6 - 1 = 5 (hits minimum)
			description:         "Very short terminal without overview hits minimum",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := LogConfig{WindowSize: 1000}
			if tc.overviewMode {
				config.TimeField = "event_time"
				config.LevelField = "level"
			}
			viewer := newLogsViewer(config, 160, tc.screenHeight)
			viewer.Update(tea.WindowSizeMsg{Width: 160, Height: tc.screenHeight})
			if viewer.tableHeight != tc.expectedTableHeight {
				t.Errorf("%s: table height = %d, want %d", tc.description, viewer.tableHeight, tc.expectedTableHeight)
			}
		})
	}
}

// TestLogsViewStructure verifies the view structure
func TestLogsViewStructure(t *testing.T) {
	testCases := []struct {
		name           string
		overviewMode   bool
		expectOverview bool
		expectTimeline bool
	}{
		{
			name:           "with_overview",
			overviewMode:   true,
			expectOverview: true,
			expectTimeline: true,
		},
		{
			name:           "without_overview",
			overviewMode:   false,
			expectOverview: false,
			expectTimeline: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			viewer := logsViewer{
				width:     160,
				height:    40,
				loading:   false,
				totalRows: 100,
				levelCounts: map[string]int{
					"error": 10,
					"info":  90,
				},
				config: LogConfig{
					WindowSize: 1000,
				},
				levelTimeSeries: map[string][]float64{
					"error": {1, 2, 3, 4, 5},
					"info":  {10, 15, 20, 25, 30},
				},
				timeLabels:   []string{"12:00", "12:05", "12:10", "12:15", "12:20"},
				overviewMode: tc.overviewMode,
			}

			view := viewer.View().Content

			// Check that header is always present
			if !contains(view, "Page 1 | 0 rows") {
				t.Error("Table page and row count should be present in view")
			}

			// Check that Timeline is present only when overview mode is active
			if tc.expectTimeline && !contains(view, "Timeline:") {
				t.Error("Timeline header should be present when overview mode is active")
			}
			if !tc.expectTimeline && contains(view, "Timeline:") {
				t.Error("Timeline header should NOT be present when overview mode is inactive")
			}

			// Check that there's no excessive spacing
			// Count double newlines in the output
			doubleNewlines := 0
			for i := 0; i < len(view)-1; i++ {
				if view[i] == '\n' && view[i+1] == '\n' {
					doubleNewlines++
				}
			}

			// There should be 0 double newlines since we removed all padding
			if doubleNewlines > 0 {
				t.Errorf("View has %d double newlines, but expected 0 (no padding between elements)", doubleNewlines)
			}
		})
	}
}
