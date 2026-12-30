package tui

import (
	"errors"
	"strings"
	"testing"
)

func TestAuditViewerShowsFailure(t *testing.T) {
	viewer := newAuditViewer(100, 30)
	updated, _ := viewer.Update(AuditResultsMsg{Err: errors.New("query failed")})
	if got := updated.(auditViewer).View().Content; !strings.Contains(got, "Audit failed: query failed") {
		t.Fatalf("failure is not visible in audit view: %q", got)
	}
}
