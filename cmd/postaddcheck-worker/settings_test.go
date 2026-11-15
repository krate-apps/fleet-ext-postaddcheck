package main

import "testing"

func TestNormalizeSettings(t *testing.T) {
	st := normalizeSettings(settings{})
	if st.WindowSec != 180 || st.IntervalSec != 15 || st.MaxAttempts != 12 {
		t.Fatalf("%+v", st)
	}
	st = normalizeSettings(settings{WindowSec: 90, IntervalSec: 20, MaxAttempts: 5})
	if st.WindowSec != 90 || st.IntervalSec != 20 || st.MaxAttempts != 5 {
		t.Fatalf("%+v", st)
	}
}
