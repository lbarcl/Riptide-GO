package riptide

import (
	"encoding/binary"
	"io"
	"net"
	"time"
)

type DisconnectReason byte

const (
	NeverConnected DisconnectReason = iota
	ConnectionRejected
	TransportError
	TimedOut
	Kicked
	ServerStopped
	Disconnected
	PoorConnection
)

type RejectReason byte

const (
	NoConnection RejectReason = iota
	AlreadyConnected
	ServerFull
	Rejected
	Custom
)

const (
	headerUnreliable byte = iota
	headerAck
	headerConnect
	headerReject
	headerHeartbeat
	headerDisconnect
	headerNotify
	headerReliable
	headerWelcome
	headerClientConnected
	headerClientDisconnected
)

type connectionState byte

const (
	stateNotConnected connectionState = iota
	stateConnecting
	statePending
	stateConnected
)

type pendingPacket struct {
	data     []byte
	lastSent time.Time
	attempts int
}

// Connection holds the protocol state shared by UDP clients and servers.
// Callbacks run during Update on the calling goroutine.
type Connection struct {
	ID                        uint16
	RTT                       int16
	SmoothRTT                 int16
	TimeoutTime               time.Duration
	CanTimeout                bool
	CanQualityDisconnect      bool
	MaxAvgSendAttempts        int
	AvgSendAttemptsResilience int
	MaxSendAttempts           int
	MaxNotifyLoss             float32
	NotifyLossResilience      int
	Metrics                   *ConnectionMetrics
	NotifyDelivered           func(uint16)
	NotifyLost                func(uint16)
	NotifyReceived            func(*Message)
	ReliableDelivered         func(uint16)

	state                  connectionState
	remote                 *net.UDPAddr
	socket                 *net.UDPConn
	tcp                    *net.TCPConn
	recvBuffer             []byte
	didReceiveConnect      bool
	lastHeartbeat          time.Time
	lastPing               byte
	pendingPing            byte
	pingSent               time.Time
	reliableNext           uint16
	reliableLast           uint16
	reliableSeen           bitfield
	notifyNext             uint16
	notifyLast             uint16
	notifySeen             uint64
	notifyAcked            uint16
	pending                map[uint16]*pendingPacket
	sendAttemptsViolations int
	lossRateViolations     int
	qualityFailure         bool
}

func newConnection(socket *net.UDPConn, remote *net.UDPAddr) *Connection {
	return &Connection{socket: socket, remote: remote, state: stateConnecting,
		RTT: -1, SmoothRTT: -1, TimeoutTime: 5 * time.Second, CanTimeout: true,
		CanQualityDisconnect: true, MaxAvgSendAttempts: 5, AvgSendAttemptsResilience: 64,
		MaxSendAttempts: 15, MaxNotifyLoss: 0.05, NotifyLossResilience: 64,
		reliableNext: 1, notifyNext: 1,
		lastHeartbeat: time.Now(), pending: make(map[uint16]*pendingPacket), Metrics: NewConnectionMetrics()}
}

func newTCPConnection(socket *net.TCPConn) *Connection {
	c := newConnection(nil, nil)
	c.tcp = socket
	return c
}

func (c *Connection) IsNotConnected() bool     { return c.state == stateNotConnected }
func (c *Connection) IsConnecting() bool       { return c.state == stateConnecting }
func (c *Connection) IsPending() bool          { return c.state == statePending }
func (c *Connection) IsConnected() bool        { return c.state == stateConnected }
func (c *Connection) RemoteAddr() *net.UDPAddr { return c.remote }
func (c *Connection) RemoteAddress() net.Addr {
	if c.tcp != nil {
		return c.tcp.RemoteAddr()
	}
	return c.remote
}
func (c *Connection) ResetTimeout() { c.lastHeartbeat = time.Now() }

func (c *Connection) sendBytes(data []byte) error {
	if c.tcp != nil {
		frame := make([]byte, 4+len(data))
		binary.LittleEndian.PutUint32(frame[:4], uint32(len(data)))
		copy(frame[4:], data)
		for len(frame) > 0 {
			n, err := c.tcp.Write(frame)
			if err != nil {
				return err
			}
			if n == 0 {
				return io.ErrShortWrite
			}
			frame = frame[n:]
		}
		return nil
	}
	_, err := c.socket.WriteToUDP(data, c.remote)
	return err
}

func (c *Connection) receiveTCP(handle func(*Message)) error {
	chunk := make([]byte, maxSize+4)
	for {
		_ = c.tcp.SetReadDeadline(time.Now().Add(100 * time.Microsecond))
		n, err := c.tcp.Read(chunk[:])
		if n > 0 {
			c.recvBuffer = append(c.recvBuffer, chunk[:n]...)
		}
		for len(c.recvBuffer) >= 4 {
			size := binary.LittleEndian.Uint32(c.recvBuffer[:4])
			if size < 1 || size > uint32(maxSize) {
				return io.ErrUnexpectedEOF
			}
			if len(c.recvBuffer) < int(size)+4 {
				break
			}
			m, decodeErr := MessageFromBytes(c.recvBuffer[4 : 4+size])
			c.recvBuffer = c.recvBuffer[4+size:]
			if decodeErr == nil {
				handle(m)
			}
		}
		if err != nil {
			if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				return nil
			}
			return err
		}
		if n == 0 {
			return io.EOF
		}
	}
}

// Send returns the sequence ID for reliable and notify packets, or zero for unreliable packets.
func (c *Connection) Send(message *Message) (uint16, error) {
	if c.IsNotConnected() {
		return 0, net.ErrClosed
	}
	switch message.SendMode {
	case Reliable:
		id := c.reliableNext
		c.reliableNext++
		message.SetBits(uint64(id), 16, 4)
		data := message.Bytes()
		c.pending[id] = &pendingPacket{data: data, lastSent: time.Now(), attempts: 1}
		c.Metrics.ReliableUniques++
		c.Metrics.ReliableOut++
		c.Metrics.ReliableBytesOut += len(data)
		return id, c.sendBytes(data)
	case Notify:
		id := c.notifyNext
		c.notifyNext++
		message.SetBits(uint64(c.notifyLast)|uint64(byte(c.notifySeen))<<16|uint64(id)<<24, 40, 4)
		data := message.Bytes()
		c.Metrics.NotifyOut++
		c.Metrics.NotifyBytesOut += len(data)
		return id, c.sendBytes(data)
	default:
		data := message.Bytes()
		c.Metrics.UnreliableOut++
		c.Metrics.UnreliableBytesOut += len(data)
		return 0, c.sendBytes(data)
	}
}

func (c *Connection) sendAck(id uint16) {
	m := createHeader(headerAck).AddUShort(c.reliableLast).AddUShort(uint16(c.reliableSeen.words[0]))
	if id == c.reliableLast {
		m.AddBool(false)
	} else {
		m.AddBool(true).AddUShort(id)
	}
	_, _ = c.Send(m)
}

func sequenceGap(a, b uint16) int {
	d := int(a) - int(b)
	if d >= -32768 && d <= 32768 {
		return d
	}
	if a <= 32768 {
		return 65536 + int(a) - int(b)
	}
	return int(a) - 65536 - int(b)
}

func (c *Connection) shouldHandleReliable(id uint16) (bool, bool) {
	gap := sequenceGap(id, c.reliableLast)
	if gap > 0 {
		if c.reliableSeen.shift(gap) {
			return false, false
		}
		c.reliableLast = id
	} else if gap < 0 {
		gap = -gap
	}
	newMessage := gap > 0 && !c.reliableSeen.isSet(gap) && id != 0
	if gap > 0 {
		c.reliableSeen.set(gap)
	}
	c.sendAck(id)
	return newMessage, true
}

func (c *Connection) handleAck(m *Message) {
	last := m.GetUShort()
	bits := m.GetUShort()
	acked := last
	if m.GetBool() {
		acked = m.GetUShort()
	}
	c.clearPending(acked)
	for i := 0; i < 16; i++ {
		if bits&(1<<i) != 0 {
			c.clearPending(last - uint16(i+1))
		}
	}
}

func (c *Connection) clearPending(id uint16) {
	if packet, ok := c.pending[id]; ok {
		delete(c.pending, id)
		c.Metrics.RollingReliableSends.Add(float64(packet.attempts))
		if c.Metrics.RollingReliableSends.Mean() > float64(c.MaxAvgSendAttempts) {
			c.sendAttemptsViolations++
			if c.sendAttemptsViolations >= c.AvgSendAttemptsResilience {
				c.qualityFailure = true
			}
		} else {
			c.sendAttemptsViolations = 0
		}
		if c.ReliableDelivered != nil {
			c.ReliableDelivered(id)
		}
	}
}

func (c *Connection) handleNotify(m *Message) bool {
	remoteLast := uint16(m.PeekBits(16, 4))
	remoteBits := byte(m.PeekBits(8, 20))
	id := uint16(m.PeekBits(16, 28))
	gap := sequenceGap(remoteLast, c.notifyAcked)
	if gap > 0 {
		for i := 1; i < gap; i++ {
			seq := c.notifyAcked + uint16(i)
			if gap-i <= 8 && remoteBits&(1<<uint(gap-i)) != 0 {
				c.Metrics.deliveredNotify()
				c.checkNotifyLoss()
				if c.NotifyDelivered != nil {
					c.NotifyDelivered(seq)
				}
			} else {
				if gap-i <= 8 {
					c.Metrics.lostNotify()
					c.checkNotifyLoss()
				}
				if c.NotifyLost != nil {
					c.NotifyLost(seq)
				}
			}
		}
		c.notifyAcked = remoteLast
		c.Metrics.deliveredNotify()
		c.checkNotifyLoss()
		if c.NotifyDelivered != nil {
			c.NotifyDelivered(remoteLast)
		}
	}
	gap = sequenceGap(id, c.notifyLast)
	if gap <= 0 {
		c.Metrics.NotifyDiscarded++
		return false
	}
	if gap >= 64 {
		c.notifySeen = 0
	} else {
		c.notifySeen <<= gap
	}
	c.notifySeen |= uint64(1) << (gap - 1)
	c.notifyLast = id
	return true
}

func (c *Connection) checkNotifyLoss() {
	if c.Metrics.RollingNotifyLossRate() > c.MaxNotifyLoss {
		c.lossRateViolations++
		if c.lossRateViolations >= c.NotifyLossResilience {
			c.qualityFailure = true
		}
	} else {
		c.lossRateViolations = 0
	}
}

func (c *Connection) updatePending(now time.Time) bool {
	if c.qualityFailure && c.CanQualityDisconnect {
		return false
	}
	retry := 50 * time.Millisecond
	if c.SmoothRTT > 0 {
		retry = time.Duration(float32(c.SmoothRTT)*1.2) * time.Millisecond
	}
	if retry < 10*time.Millisecond {
		retry = 10 * time.Millisecond
	}
	for _, p := range c.pending {
		if now.Sub(p.lastSent) < retry {
			continue
		}
		if p.attempts >= c.MaxSendAttempts && c.CanQualityDisconnect {
			return false
		}
		_ = c.sendBytes(p.data)
		c.Metrics.ReliableOut++
		c.Metrics.ReliableBytesOut += len(p.data)
		p.lastSent, p.attempts = now, p.attempts+1
	}
	return true
}

func (c *Connection) recordReceived(m *Message) {
	size := m.BytesInUse()
	switch m.SendMode {
	case Notify:
		c.Metrics.NotifyIn++
		c.Metrics.NotifyBytesIn += size
	case Reliable:
		c.Metrics.ReliableIn++
		c.Metrics.ReliableBytesIn += size
	default:
		c.Metrics.UnreliableIn++
		c.Metrics.UnreliableBytesIn += size
	}
}

func (c *Connection) setRTT(value int16) {
	if c.RTT < 0 {
		c.SmoothRTT = value
	} else {
		c.SmoothRTT = int16(float32(c.SmoothRTT)*0.7 + float32(value)*0.3)
	}
	c.RTT = value
}

func (c *Connection) sendHeartbeat() {
	c.pendingPing = c.lastPing
	c.lastPing++
	c.pingSent = time.Now()
	_, _ = c.Send(createHeader(headerHeartbeat).AddByte(c.pendingPing).AddShort(c.RTT))
}
