package tui

import (
	"strings"
	"testing"

	"github.com/Slach/clickhouse-timeline/pkg/models"
)

func TestRenderMainPageShowsSelectedCategory(t *testing.T) {
	app := &App{categoryType: CategoryTable, mainMessage: "Ready"}
	app.state = &models.AppState{}
	got := app.renderMainPage()
	if !strings.Contains(got, "Set flamegraph category to tables") {
		t.Fatalf("renderMainPage() did not show selected category: %q", got)
	}
}
