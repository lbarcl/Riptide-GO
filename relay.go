package riptide

import "fmt"

// MessageRelayFilter selects message IDs which a server forwards to other clients.
type MessageRelayFilter struct{ enabled []bool }

func NewMessageRelayFilter(size int, ids ...uint16) *MessageRelayFilter {
	if size < 0 {
		panic("negative relay filter size")
	}
	f := &MessageRelayFilter{enabled: make([]bool, size)}
	for _, id := range ids {
		f.EnableRelay(id)
	}
	return f
}

func (f *MessageRelayFilter) EnableRelay(id uint16) {
	if int(id) >= len(f.enabled) {
		panic(fmt.Sprintf("relay filter too small for message ID %d", id))
	}
	f.enabled[id] = true
}
func (f *MessageRelayFilter) DisableRelay(id uint16) {
	if int(id) >= len(f.enabled) {
		panic(fmt.Sprintf("relay filter too small for message ID %d", id))
	}
	f.enabled[id] = false
}
func (f *MessageRelayFilter) ShouldRelay(id uint16) bool {
	return int(id) < len(f.enabled) && f.enabled[id]
}
