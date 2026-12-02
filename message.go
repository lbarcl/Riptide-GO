package riptide

import (
	"fmt"
	"math"
	"sync"
)

type MessageSendMode byte

const (
	Unreliable MessageSendMode = 0
	Notify     MessageSendMode = 6
	Reliable   MessageSendMode = 7
)

const MaxHeaderSize = 44
const DefaultMaxPayloadSize = 1225

var maxPayloadSize = DefaultMaxPayloadSize
var maxSize = DefaultMaxPayloadSize + (MaxHeaderSize+7)/8
var activePeers int
var sizeMu sync.RWMutex

func MaxPayloadSize() int { sizeMu.RLock(); defer sizeMu.RUnlock(); return maxPayloadSize }
func MaxSize() int        { sizeMu.RLock(); defer sizeMu.RUnlock(); return maxSize }

// SetMaxPayloadSize must be called before starting any client or server.
func SetMaxPayloadSize(size int) error {
	sizeMu.Lock()
	defer sizeMu.Unlock()
	if activePeers != 0 {
		return fmt.Errorf("cannot change payload size while a peer is running")
	}
	if size < 0 {
		return fmt.Errorf("negative payload size")
	}
	maxPayloadSize = size
	maxSize = size + (MaxHeaderSize+7)/8
	return nil
}

func peerStarted() { sizeMu.Lock(); activePeers++; sizeMu.Unlock() }
func peerStopped() { sizeMu.Lock(); activePeers--; sizeMu.Unlock() }

// Message stores bits in the same least-significant-bit-first order as Riptide C#.
type Message struct {
	data     []byte
	readBit  int
	writeBit int
	SendMode MessageSendMode
}

func Create() *Message { return &Message{data: make([]byte, MaxSize())} }

// Release is kept for code ported from C#. Go garbage collection manages messages.
func (m *Message) Release() {}

func CreateMessage(mode MessageSendMode) *Message {
	return createHeader(byte(mode))
}

func createHeader(header byte) *Message {
	m := Create()
	m.data[0] = header
	switch {
	case header == byte(Notify):
		m.SendMode = Notify
		m.readBit, m.writeBit = 44, 44
	case header >= byte(Reliable):
		m.SendMode = Reliable
		m.readBit, m.writeBit = 20, 20
	default:
		m.SendMode = Unreliable
		m.readBit, m.writeBit = 4, 4
	}
	return m
}

func CreateMessageWithID(mode MessageSendMode, id uint16) *Message {
	return CreateMessage(mode).AddVarULong(uint64(id))
}

func MessageFromBytes(data []byte) (*Message, error) {
	if len(data) == 0 || len(data) > MaxSize() {
		return nil, fmt.Errorf("invalid message size: %d", len(data))
	}
	m := Create()
	copy(m.data[:], data)
	m.writeBit = len(data) * 8
	header := data[0] & 15
	switch {
	case header == byte(Notify):
		m.SendMode, m.readBit = Notify, 44
	case header >= byte(Reliable):
		m.SendMode, m.readBit = Reliable, 20
	default:
		m.SendMode, m.readBit = Unreliable, 4
	}
	if m.readBit > m.writeBit {
		return nil, fmt.Errorf("truncated message header")
	}
	return m, nil
}

func (m *Message) Bytes() []byte      { return append([]byte(nil), m.data[:m.BytesInUse()]...) }
func (m *Message) ReadBits() int      { return m.readBit }
func (m *Message) UnreadBits() int    { return m.writeBit - m.readBit }
func (m *Message) WrittenBits() int   { return m.writeBit }
func (m *Message) UnwrittenBits() int { return len(m.data)*8 - m.writeBit }
func (m *Message) BytesInUse() int    { return (m.writeBit + 7) / 8 }

func (m *Message) ReserveBits(amount int) *Message {
	m.requireWrite(amount)
	m.writeBit += amount
	return m
}

func (m *Message) SkipBits(amount int) *Message {
	m.requireRead(amount)
	m.readBit += amount
	return m
}

func (m *Message) requireWrite(n int) {
	if n < 0 || n > m.UnwrittenBits() {
		panic("message capacity exceeded")
	}
}
func (m *Message) requireRead(n int) {
	if n < 0 || n > m.UnreadBits() {
		panic("message data exhausted")
	}
}

func (m *Message) SetBits(value uint64, amount, startBit int) *Message {
	if amount < 0 || amount > 64 || startBit < 0 || startBit+amount > len(m.data)*8 {
		panic("invalid bit range")
	}
	for i := 0; i < amount; i++ {
		pos := startBit + i
		mask := byte(1 << (pos % 8))
		if value&(uint64(1)<<i) != 0 {
			m.data[pos/8] |= mask
		} else {
			m.data[pos/8] &^= mask
		}
	}
	return m
}

func (m *Message) PeekBits(amount, startBit int) uint64 {
	if amount < 0 || amount > 64 || startBit < 0 || startBit+amount > m.writeBit {
		panic("invalid bit range")
	}
	var value uint64
	for i := 0; i < amount; i++ {
		pos := startBit + i
		if m.data[pos/8]&(1<<(pos%8)) != 0 {
			value |= uint64(1) << i
		}
	}
	return value
}

func (m *Message) AddBits(value uint64, amount int) *Message {
	m.requireWrite(amount)
	m.SetBits(value, amount, m.writeBit)
	m.writeBit += amount
	return m
}

func (m *Message) GetBits(amount int) uint64 {
	if amount < 0 || amount > 64 || amount > m.UnreadBits() {
		return 0
	}
	value := m.PeekBits(amount, m.readBit)
	m.readBit += amount
	return value
}

func (m *Message) AddMessage(other *Message) *Message {
	return m.AddMessageBits(other, other.UnreadBits(), other.readBit)
}

func (m *Message) AddMessageBits(other *Message, amount, startBit int) *Message {
	if amount < 0 || startBit < 0 || startBit+amount > other.writeBit {
		panic("invalid message bit range")
	}
	m.requireWrite(amount)
	for i := startBit; i < startBit+amount; i++ {
		m.AddBits(other.PeekBits(1, i), 1)
	}
	return m
}

func (m *Message) AddVarULong(value uint64) *Message {
	for value >= 128 {
		m.AddByte(byte(value) | 128)
		value >>= 7
	}
	return m.AddByte(byte(value))
}

func (m *Message) GetVarULong() uint64 {
	var value uint64
	for shift := uint(0); shift < 70; shift += 7 {
		b := m.GetByte()
		if shift == 63 && b > 1 {
			return 0
		}
		value |= uint64(b&127) << shift
		if b&128 == 0 {
			return value
		}
	}
	return 0
}

func (m *Message) AddVarLong(value int64) *Message {
	return m.AddVarULong(uint64(value<<1) ^ uint64(value>>63))
}
func (m *Message) GetVarLong() int64        { v := m.GetVarULong(); return int64(v>>1) ^ -int64(v&1) }
func (m *Message) AddByte(v byte) *Message  { return m.AddBits(uint64(v), 8) }
func (m *Message) GetByte() byte            { return byte(m.GetBits(8)) }
func (m *Message) AddSByte(v int8) *Message { return m.AddByte(byte(v)) }
func (m *Message) GetSByte() int8           { return int8(m.GetByte()) }
func (m *Message) AddBool(v bool) *Message {
	if v {
		return m.AddBits(1, 1)
	}
	return m.AddBits(0, 1)
}
func (m *Message) GetBool() bool                { return m.GetBits(1) != 0 }
func (m *Message) AddShort(v int16) *Message    { return m.AddBits(uint64(uint16(v)), 16) }
func (m *Message) GetShort() int16              { return int16(m.GetBits(16)) }
func (m *Message) AddUShort(v uint16) *Message  { return m.AddBits(uint64(v), 16) }
func (m *Message) GetUShort() uint16            { return uint16(m.GetBits(16)) }
func (m *Message) AddInt(v int32) *Message      { return m.AddBits(uint64(uint32(v)), 32) }
func (m *Message) GetInt() int32                { return int32(m.GetBits(32)) }
func (m *Message) AddUInt(v uint32) *Message    { return m.AddBits(uint64(v), 32) }
func (m *Message) GetUInt() uint32              { return uint32(m.GetBits(32)) }
func (m *Message) AddLong(v int64) *Message     { return m.AddBits(uint64(v), 64) }
func (m *Message) GetLong() int64               { return int64(m.GetBits(64)) }
func (m *Message) AddULong(v uint64) *Message   { return m.AddBits(v, 64) }
func (m *Message) GetULong() uint64             { return m.GetBits(64) }
func (m *Message) AddFloat(v float32) *Message  { return m.AddUInt(math.Float32bits(v)) }
func (m *Message) GetFloat() float32            { return math.Float32frombits(m.GetUInt()) }
func (m *Message) AddDouble(v float64) *Message { return m.AddULong(math.Float64bits(v)) }
func (m *Message) GetDouble() float64           { return math.Float64frombits(m.GetULong()) }

func (m *Message) AddBytes(value []byte, includeLength ...bool) *Message {
	if len(includeLength) == 0 || includeLength[0] {
		m.AddVarULong(uint64(len(value)))
	}
	m.requireWrite(len(value) * 8)
	for _, b := range value {
		m.AddByte(b)
	}
	return m
}

func (m *Message) AddBytesRange(value []byte, startIndex, amount int, includeLength ...bool) *Message {
	if startIndex < 0 || amount < 0 || startIndex+amount > len(value) {
		panic("invalid byte range")
	}
	return m.AddBytes(value[startIndex:startIndex+amount], includeLength...)
}

func (m *Message) GetBytes(amount ...int) []byte {
	n := 0
	if len(amount) == 0 {
		n = int(m.GetVarULong())
	} else {
		n = amount[0]
	}
	if n < 0 || n > m.UnreadBits()/8 {
		panic("message data exhausted")
	}
	value := make([]byte, n)
	for i := range value {
		value[i] = m.GetByte()
	}
	return value
}

func (m *Message) AddString(value string) *Message { return m.AddBytes([]byte(value)) }
func (m *Message) GetString() string {
	length := int(m.GetVarULong())
	if length < 0 {
		return ""
	}
	if length > m.UnreadBits()/8 {
		length = m.UnreadBits() / 8
	}
	return string(m.GetBytes(length))
}
