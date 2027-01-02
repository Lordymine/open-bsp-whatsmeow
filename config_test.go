package main

import "testing"

// A history sync is imported up to 128 MB unless HISTORY_MAX_MB says otherwise, and a
// value that is no count of MB stops the bridge at start.
func TestHistoryMaxMB(t *testing.T) {
	if mb, err := historyMaxMB(""); err != nil || mb != 128 {
		t.Errorf("unset: %d %v, want 128", mb, err)
	}
	if mb, err := historyMaxMB("8"); err != nil || mb != 8 {
		t.Errorf("8: %d %v", mb, err)
	}
	for _, raw := range []string{"0", "-5", "8MB", "1.5", "99999999"} {
		if _, err := historyMaxMB(raw); err == nil {
			t.Errorf("%q should be refused", raw)
		}
	}
}
