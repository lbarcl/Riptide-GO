package riptide

import "testing"

func TestMessageRelayFilter(t *testing.T) {
	f := NewMessageRelayFilter(9, 1, 8)
	if !f.ShouldRelay(1) || !f.ShouldRelay(8) || f.ShouldRelay(9) {
		t.Fatal("initial relay selection is wrong")
	}
	f.DisableRelay(1)
	if f.ShouldRelay(1) {
		t.Fatal("disabled ID still relays")
	}
}
