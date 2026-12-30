package tui

import (
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
)

func TestRangePickerCustomRangeFromInputAndButton(t *testing.T) {
	for _, tc := range []struct {
		name        string
		mode        int
		buttonIndex int
	}{
		{name: "input", mode: 1},
		{name: "button", mode: 2, buttonIndex: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			picker := newRangePicker(time.Now(), time.Now(), 80, 24)
			picker.mode = tc.mode
			picker.buttonIndex = tc.buttonIndex
			picker.customInput.SetValue("now-1h")
			_, cmd := picker.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
			if cmd == nil {
				t.Fatal("valid custom range did not produce a selection")
			}
			msg, ok := cmd().(RangeSelectedMsg)
			if !ok || !msg.FromTime.Before(msg.ToTime) || msg.Canceled {
				t.Fatalf("unexpected range selection: %#v", msg)
			}

			picker.customInput.SetValue("invalid")
			updated, _ := picker.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
			if updated.(rangePicker).err == nil {
				t.Fatal("invalid custom range did not show an error")
			}
		})
	}
}
