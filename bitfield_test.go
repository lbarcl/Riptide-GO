package riptide

import "testing"

func TestReliableReceiveWindow(t *testing.T) {
	var b bitfield
	for i := 0; i < 1200; i++ {
		if b.shift(1) {
			t.Fatalf("discarded delivered sequence at %d", i)
		}
		if b.isSet(1) {
			t.Fatalf("new sequence marked duplicate at %d", i)
		}
		b.set(1)
	}
	if !b.isSet(1) {
		t.Fatal("duplicate was not recorded")
	}
}
