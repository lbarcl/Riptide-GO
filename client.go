package riptide

import (
	"errors"
	"net"
	"time"
)

// Client is a Riptide UDP client. Call Update regularly to receive messages,
// send heartbeats, and resend reliable packets.
type Client struct {
	Connection            *Connection
	Connected             func()
	ConnectionFailed      func(RejectReason, *Message)
	MessageReceived       func(uint16, *Message)
	Disconnected          func(DisconnectReason, *Message)
	ClientConnected       func(uint16)
	ClientDisconnected    func(uint16)
	Handlers              map[uint16]func(*Message)
	HeartbeatInterval     time.Duration
	ConnectTimeoutTime    time.Duration
	MaxConnectionAttempts int
	connectionAttempts    int
	connectMessage        *Message
	nextHeartbeat         time.Time
	useTCP                bool
}

func NewClient() *Client {
	return &Client{HeartbeatInterval: time.Second, ConnectTimeoutTime: 10 * time.Second, MaxConnectionAttempts: 5,
		Handlers: make(map[uint16]func(*Message))}
}

func NewTCPClient() *Client {
	c := NewClient()
	c.useTCP = true
	return c
}

func (c *Client) ID() uint16 {
	if c.Connection == nil {
		return 0
	}
	return c.Connection.ID
}
func (c *Client) IsConnected() bool  { return c.Connection != nil && c.Connection.IsConnected() }
func (c *Client) IsConnecting() bool { return c.Connection != nil && c.Connection.IsConnecting() }
func (c *Client) IsPending() bool    { return c.Connection != nil && c.Connection.IsPending() }

// Connect starts the Riptide UDP handshake. address may be an IPv4 or IPv6 host:port.
// Optional data must be an empty-header Message created with Create().
func (c *Client) Connect(address string, data ...*Message) error {
	c.Disconnect()
	if c.useTCP {
		remote, err := net.ResolveTCPAddr("tcp", address)
		if err != nil {
			return err
		}
		socket, err := net.DialTCP("tcp", nil, remote)
		if err != nil {
			return err
		}
		_ = socket.SetNoDelay(true)
		c.Connection = newTCPConnection(socket)
	} else {
		remote, err := net.ResolveUDPAddr("udp", address)
		if err != nil {
			return err
		}
		local := &net.UDPAddr{IP: net.IPv4zero}
		if remote.IP.To4() == nil {
			local.IP = net.IPv6zero
		}
		socket, err := net.ListenUDP("udp", local)
		if err != nil {
			return err
		}
		c.Connection = newConnection(socket, remote)
	}
	peerStarted()
	c.connectMessage = createHeader(headerConnect)
	if len(data) > 0 && data[0] != nil {
		c.connectMessage.AddMessage(data[0])
	}
	c.connectionAttempts = 0
	c.nextHeartbeat = time.Time{}
	c.heartbeat(time.Now())
	return nil
}

func (c *Client) heartbeat(now time.Time) {
	if c.Connection == nil || now.Before(c.nextHeartbeat) {
		return
	}
	conn := c.Connection
	switch conn.state {
	case stateConnecting:
		if c.connectionAttempts >= c.MaxConnectionAttempts {
			c.close(NeverConnected, nil, NoConnection)
			return
		}
		_, _ = conn.Send(c.connectMessage)
		c.connectionAttempts++
	case statePending:
		if conn.CanTimeout && now.Sub(conn.lastHeartbeat) > c.ConnectTimeoutTime {
			c.close(TimedOut, nil, NoConnection)
			return
		}
	case stateConnected:
		if conn.CanTimeout && now.Sub(conn.lastHeartbeat) > conn.TimeoutTime {
			c.close(TimedOut, nil, NoConnection)
			return
		}
		conn.sendHeartbeat()
	}
	c.nextHeartbeat = now.Add(c.HeartbeatInterval)
}

func (c *Client) Send(message *Message) (uint16, error) {
	if c.Connection == nil {
		return 0, net.ErrClosed
	}
	return c.Connection.Send(message)
}

func (c *Client) Disconnect() {
	if c.Connection == nil || c.Connection.IsNotConnected() {
		return
	}
	_, _ = c.Connection.Send(createHeader(headerDisconnect))
	c.close(Disconnected, nil, NoConnection)
}

func (c *Client) close(reason DisconnectReason, message *Message, reject RejectReason) {
	conn := c.Connection
	if conn == nil || conn.IsNotConnected() {
		return
	}
	conn.state = stateNotConnected
	peerStopped()
	if conn.tcp != nil {
		_ = conn.tcp.Close()
	} else {
		_ = conn.socket.Close()
	}
	clear(conn.pending)
	if reason == NeverConnected || reason == ConnectionRejected {
		if c.ConnectionFailed != nil {
			c.ConnectionFailed(reject, message)
		}
	} else if c.Disconnected != nil {
		c.Disconnected(reason, message)
	}
}

// Update polls available UDP packets and runs callbacks on the caller's goroutine.
func (c *Client) Update() error {
	if c.Connection == nil || c.Connection.IsNotConnected() {
		return nil
	}
	now := time.Now()
	c.heartbeat(now)
	if c.Connection.IsNotConnected() {
		return nil
	}
	if !c.Connection.updatePending(now) {
		c.close(PoorConnection, nil, NoConnection)
		return nil
	}
	if c.useTCP {
		err := c.Connection.receiveTCP(c.handle)
		if err != nil {
			c.close(TransportError, nil, NoConnection)
		}
		return err
	}
	packet := make([]byte, maxSize)
	for {
		_ = c.Connection.socket.SetReadDeadline(time.Now().Add(time.Millisecond))
		n, from, err := c.Connection.socket.ReadFromUDP(packet[:])
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				return nil
			}
			c.close(TransportError, nil, NoConnection)
			return err
		}
		if !from.IP.Equal(c.Connection.remote.IP) || from.Port != c.Connection.remote.Port {
			continue
		}
		m, err := MessageFromBytes(packet[:n])
		if err != nil {
			continue
		}
		c.handle(m)
		if c.Connection.IsNotConnected() {
			return nil
		}
	}
}

func (c *Client) handle(m *Message) {
	conn := c.Connection
	conn.recordReceived(m)
	header := m.data[0] & 15
	if m.SendMode == Notify {
		if conn.handleNotify(m) && conn.NotifyReceived != nil {
			conn.NotifyReceived(m)
		}
		return
	}
	if m.SendMode == Reliable {
		handle, valid := conn.shouldHandleReliable(uint16(m.PeekBits(16, 4)))
		if !valid {
			c.close(PoorConnection, nil, NoConnection)
			return
		}
		if !handle {
			conn.Metrics.ReliableDiscarded++
			return
		}
	}
	switch header {
	case headerUnreliable, headerReliable:
		if !conn.IsConnected() {
			return
		}
		id := uint16(m.GetVarULong())
		if c.MessageReceived != nil {
			c.MessageReceived(id, m)
		}
		if handler := c.Handlers[id]; handler != nil {
			handler(m)
		}
	case headerAck:
		conn.handleAck(m)
	case headerConnect:
		if conn.IsConnecting() {
			conn.state = statePending
			conn.ResetTimeout()
		}
	case headerReject:
		if !conn.IsConnected() {
			c.close(ConnectionRejected, m, RejectReason(m.GetByte()))
		}
	case headerHeartbeat:
		id := m.GetByte()
		if id == conn.pendingPing {
			rtt := time.Since(conn.pingSent).Milliseconds()
			if rtt < 1 {
				rtt = 1
			}
			if rtt > 32767 {
				rtt = 32767
			}
			conn.setRTT(int16(rtt))
		}
		conn.ResetTimeout()
	case headerDisconnect:
		c.close(DisconnectReason(m.GetByte()), m, NoConnection)
	case headerWelcome:
		if conn.IsConnecting() || conn.IsPending() {
			conn.ID = m.GetUShort()
			conn.state = stateConnected
			conn.ResetTimeout()
			_, _ = conn.Send(createHeader(headerWelcome).AddUShort(conn.ID))
			if c.Connected != nil {
				c.Connected()
			}
		}
	case headerClientConnected:
		if c.ClientConnected != nil {
			c.ClientConnected(m.GetUShort())
		}
	case headerClientDisconnected:
		if c.ClientDisconnected != nil {
			c.ClientDisconnected(m.GetUShort())
		}
	}
}
