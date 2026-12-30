package tui

import (
	"strings"
	"testing"
	"time"
)

func TestHeatmapSelectionTimeUsesIntervalAndTimezone(t *testing.T) {
	timestamp := time.Date(2025, 4, 3, 13, 42, 17, 0, time.UTC)
	tests := []struct {
		interval string
		want     string
	}{
		{"1 MINUTE", "16:42:17"},
		{"10 MINUTE", "16:42:17"},
		{"1 HOUR", "16:00:00"},
		{"1 DAY", "2025-04-03 16:42:17"},
	}
	for _, tt := range tests {
		for _, selectedRow := range []int{0, 1} {
			name := tt.interval
			if selectedRow == 0 {
				name += "/header"
			} else {
				name += "/cell"
			}
			t.Run(name, func(t *testing.T) {
				viewer := newHeatmapViewer(CategoryTable, timestamp, timestamp, ScaleLinear, MetricCount, 80, 24)
				viewer.loading = false
				viewer.timestamps = []time.Time{timestamp}
				viewer.categories = []string{"events"}
				viewer.valueMap = map[string]map[time.Time]float64{"events": {timestamp: 42}}
				viewer.interval = tt.interval
				viewer.tzLocation = time.FixedZone("UTC+3", 3*60*60)
				viewer.selectedRow = selectedRow
				viewer.selectedCol = 1
				if got := viewer.View().Content; !strings.Contains(got, "@ "+tt.want) && !strings.Contains(got, "Column: "+tt.want) {
					t.Fatalf("selection time %q missing from view: %s", tt.want, got)
				}
			})
		}
	}
}
