package riptide

import (
	"bytes"
	"testing"
)

func TestMessageWireLayout(t *testing.T) {
	m := CreateMessageWithID(Unreliable, 300).AddBool(true).AddUShort(0x1234).AddString("go")
	want := []byte{0xc0, 0x2a, 0x90, 0x46, 0x42, 0xe0, 0xec, 0x0d}
	if got := m.Bytes(); !bytes.Equal(got, want) {
		t.Fatalf("wire bytes = %x, want %x", got, want)
	}
	decoded, err := MessageFromBytes(want)
	if err != nil {
		t.Fatal(err)
	}
	if id, flag, num, value := decoded.GetVarULong(), decoded.GetBool(), decoded.GetUShort(), decoded.GetString(); id != 300 || !flag || num != 0x1234 || value != "go" {
		t.Fatalf("decoded = %d %t %x %q", id, flag, num, value)
	}
}

func TestMessageBounds(t *testing.T) {
	if _, err := MessageFromBytes(nil); err == nil {
		t.Fatal("empty packet accepted")
	}
	if _, err := MessageFromBytes([]byte{byte(Reliable)}); err == nil {
		t.Fatal("short reliable header accepted")
	}
}

func TestMessageArrays(t *testing.T) {
	m := CreateMessage(Unreliable).AddBools([]bool{true, false, true}).AddInts([]int32{-1, 300}).AddStrings([]string{"", "é"})
	r, err := MessageFromBytes(m.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	b, n, s := r.GetBools(), r.GetInts(), r.GetStrings()
	if len(b) != 3 || !b[0] || b[1] || !b[2] || len(n) != 2 || n[0] != -1 || n[1] != 300 || len(s) != 2 || s[0] != "" || s[1] != "é" {
		t.Fatalf("decoded arrays: %v %v %v", b, n, s)
	}
}

func TestPayloadSizeConfiguration(t *testing.T) {
	old := MaxPayloadSize()
	if err := SetMaxPayloadSize(16); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = SetMaxPayloadSize(old) }()
	if MaxSize() != 22 {
		t.Fatalf("max size = %d", MaxSize())
	}
	m := CreateMessage(Unreliable).AddBytes(make([]byte, 16), false)
	if m.BytesInUse() != 17 {
		t.Fatalf("packet size = %d", m.BytesInUse())
	}
}
