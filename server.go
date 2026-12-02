package riptide

import (
	"errors"
	"fmt"
	"net"
	"time"
)

// Server is a Riptide UDP server. Update dispatches received packets and callbacks.
type Server struct {
	ClientConnected    func(*Connection)
	ConnectionFailed   func(*Connection)
	MessageReceived    func(*Connection, uint16, *Message)
	ClientDisconnected func(*Connection, DisconnectReason)
	HandleConnection   func(*Connection, *Message)
	Handlers           map[uint16]func(uint16, *Message)
	RelayFilter        *MessageRelayFilter
	HeartbeatInterval  time.Duration
	ConnectTimeoutTime time.Duration
	MaxClientCount     uint16
	Port               uint16
	IsRunning          bool
	socket             *net.UDPConn
	listener           *net.TCPListener
	useTCP             bool
	connections        map[string]*Connection
	clients            map[uint16]*Connection
	pending            map[*Connection]bool
	availableIDs       []uint16
	nextHeartbeat      time.Time
}

func NewServer() *Server {
	return &Server{HeartbeatInterval: time.Second, ConnectTimeoutTime: 10 * time.Second,
		Handlers: make(map[uint16]func(uint16, *Message))}
}

func NewTCPServer() *Server {
	s := NewServer()
	s.useTCP = true
	return s
}

func (s *Server) Start(port, maxClientCount uint16) error {
	s.Stop()
	if maxClientCount == 65535 {
		return fmt.Errorf("max client count must be at most 65534")
	}
	if s.useTCP {
		listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv6zero, Port: int(port)})
		if err != nil {
			return err
		}
		s.listener = listener
		s.Port = uint16(listener.Addr().(*net.TCPAddr).Port)
	} else {
		socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4zero, Port: int(port)})
		if err != nil {
			return err
		}
		s.socket = socket
		s.Port = uint16(socket.LocalAddr().(*net.UDPAddr).Port)
	}
	s.MaxClientCount = maxClientCount
	s.connections = make(map[string]*Connection)
	s.clients = make(map[uint16]*Connection)
	s.pending = make(map[*Connection]bool)
	s.availableIDs = make([]uint16, maxClientCount)
	for i := range s.availableIDs {
		s.availableIDs[i] = uint16(i + 1)
	}
	s.IsRunning = true
	peerStarted()
	s.nextHeartbeat = time.Now().Add(s.HeartbeatInterval)
	return nil
}

func (s *Server) ClientCount() int { return len(s.clients) }
func (s *Server) Clients() []*Connection {
	result := make([]*Connection, 0, len(s.clients))
	for _, c := range s.clients {
		result = append(result, c)
	}
	return result
}
func (s *Server) TryGetClient(id uint16) (*Connection, bool) { c, ok := s.clients[id]; return c, ok }

func (s *Server) Send(message *Message, toClient uint16) (uint16, error) {
	c, ok := s.clients[toClient]
	if !ok {
		return 0, fmt.Errorf("client %d is not connected", toClient)
	}
	return c.Send(message)
}

func (s *Server) SendToAll(message *Message, except ...uint16) error {
	for id, c := range s.clients {
		if len(except) > 0 && id == except[0] {
			continue
		}
		if _, err := c.Send(message); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) Accept(c *Connection) error {
	if !s.pending[c] {
		return fmt.Errorf("connection is not pending")
	}
	delete(s.pending, c)
	return s.accept(c)
}

func (s *Server) accept(c *Connection) error {
	if len(s.availableIDs) == 0 {
		s.reject(c, ServerFull, nil)
		return fmt.Errorf("server is full")
	}
	if c.ID != 0 {
		s.reject(c, AlreadyConnected, nil)
		return fmt.Errorf("already connected")
	}
	c.ID = s.availableIDs[0]
	s.availableIDs = s.availableIDs[1:]
	s.clients[c.ID] = c
	c.ResetTimeout()
	_, err := c.Send(createHeader(headerWelcome).AddUShort(c.ID))
	return err
}

func (s *Server) Reject(c *Connection, message *Message) error {
	if !s.pending[c] {
		return fmt.Errorf("connection is not pending")
	}
	delete(s.pending, c)
	reason := Rejected
	if message != nil {
		reason = Custom
	}
	s.reject(c, reason, message)
	return nil
}

func (s *Server) reject(c *Connection, reason RejectReason, data *Message) {
	if reason != AlreadyConnected {
		m := createHeader(headerReject).AddByte(byte(reason))
		if data != nil {
			m.AddMessage(data)
		}
		for i := 0; i < 3; i++ {
			_, _ = c.Send(m)
		}
	}
	delete(s.connections, c.RemoteAddress().String())
	delete(s.pending, c)
	c.state = stateNotConnected
	clear(c.pending)
	if c.tcp != nil {
		_ = c.tcp.Close()
	}
}

func (s *Server) DisconnectClient(id uint16, data ...*Message) error {
	c, ok := s.clients[id]
	if !ok {
		return fmt.Errorf("client %d is not connected", id)
	}
	m := createHeader(headerDisconnect).AddByte(byte(Kicked))
	if len(data) > 0 && data[0] != nil {
		m.AddMessage(data[0])
	}
	_, err := c.Send(m)
	s.remove(c, Kicked)
	return err
}

func (s *Server) remove(c *Connection, reason DisconnectReason) {
	if c.IsNotConnected() {
		return
	}
	wasConnected, wasPending := c.IsConnected(), c.IsPending()
	delete(s.connections, c.RemoteAddress().String())
	delete(s.pending, c)
	if c.ID != 0 {
		delete(s.clients, c.ID)
		s.availableIDs = append(s.availableIDs, c.ID)
	}
	c.state = stateNotConnected
	clear(c.pending)
	if c.tcp != nil {
		_ = c.tcp.Close()
	}
	if wasConnected {
		_ = s.SendToAll(createHeader(headerClientDisconnected).AddUShort(c.ID))
		if s.ClientDisconnected != nil {
			s.ClientDisconnected(c, reason)
		}
	} else if wasPending && s.ConnectionFailed != nil {
		s.ConnectionFailed(c)
	}
}

func (s *Server) Stop() {
	if !s.IsRunning {
		return
	}
	_ = s.SendToAll(createHeader(headerDisconnect).AddByte(byte(ServerStopped)))
	for _, c := range s.connections {
		c.state = stateNotConnected
		clear(c.pending)
		if c.tcp != nil {
			_ = c.tcp.Close()
		}
	}
	if s.useTCP {
		_ = s.listener.Close()
	} else {
		_ = s.socket.Close()
	}
	s.IsRunning = false
	peerStopped()
	s.connections, s.clients, s.pending = nil, nil, nil
}

func (s *Server) Update() error {
	if !s.IsRunning {
		return nil
	}
	now := time.Now()
	if !now.Before(s.nextHeartbeat) {
		for _, c := range s.connections {
			limit := c.TimeoutTime
			if c.IsPending() {
				limit = s.ConnectTimeoutTime
			}
			if c.CanTimeout && now.Sub(c.lastHeartbeat) > limit {
				s.remove(c, TimedOut)
			}
		}
		s.nextHeartbeat = now.Add(s.HeartbeatInterval)
	}
	for _, c := range s.connections {
		if !c.updatePending(now) {
			s.remove(c, PoorConnection)
		}
	}
	if s.useTCP {
		return s.updateTCP()
	}
	packet := make([]byte, maxSize)
	for {
		_ = s.socket.SetReadDeadline(time.Now().Add(time.Millisecond))
		n, remote, err := s.socket.ReadFromUDP(packet[:])
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				return nil
			}
			return err
		}
		if n == 0 {
			continue
		}
		header := packet[0] & 15
		c := s.connections[remote.String()]
		if header == headerConnect {
			if c != nil {
				continue
			}
			c = newConnection(s.socket, remote)
			s.connections[remote.String()] = c
		} else if c == nil || c.IsNotConnected() {
			continue
		}
		m, err := MessageFromBytes(packet[:n])
		if err != nil {
			continue
		}
		s.handle(c, m)
	}
}

func (s *Server) updateTCP() error {
	for {
		_ = s.listener.SetDeadline(time.Now().Add(time.Millisecond))
		socket, err := s.listener.AcceptTCP()
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				break
			}
			return err
		}
		_ = socket.SetNoDelay(true)
		c := newTCPConnection(socket)
		s.connections[socket.RemoteAddr().String()] = c
	}
	for _, c := range s.connections {
		if c.IsNotConnected() {
			continue
		}
		if err := c.receiveTCP(func(m *Message) { s.handle(c, m) }); err != nil {
			s.remove(c, TransportError)
		}
	}
	return nil
}

func (s *Server) handle(c *Connection, m *Message) {
	c.recordReceived(m)
	header := m.data[0] & 15
	if m.SendMode == Notify {
		if c.handleNotify(m) && c.NotifyReceived != nil {
			c.NotifyReceived(m)
		}
		return
	}
	if m.SendMode == Reliable {
		handle, valid := c.shouldHandleReliable(uint16(m.PeekBits(16, 4)))
		if !valid {
			s.remove(c, PoorConnection)
			return
		}
		if !handle {
			c.Metrics.ReliableDiscarded++
			return
		}
	}
	switch header {
	case headerUnreliable, headerReliable:
		if !c.IsConnected() {
			return
		}
		id := uint16(m.GetVarULong())
		if s.RelayFilter != nil && s.RelayFilter.ShouldRelay(id) {
			_ = s.SendToAll(m, c.ID)
			return
		}
		if s.MessageReceived != nil {
			s.MessageReceived(c, id, m)
		}
		if handler := s.Handlers[id]; handler != nil {
			handler(c.ID, m)
		}
	case headerAck:
		c.handleAck(m)
	case headerConnect:
		if c.didReceiveConnect {
			return
		}
		c.didReceiveConnect = true
		c.state = statePending
		c.ResetTimeout()
		if s.HandleConnection == nil {
			_ = s.accept(c)
		} else if len(s.clients) >= int(s.MaxClientCount) {
			s.reject(c, ServerFull, nil)
		} else {
			s.pending[c] = true
			_, _ = c.Send(createHeader(headerConnect))
			s.HandleConnection(c, m)
		}
	case headerHeartbeat:
		if c.IsConnected() {
			id := m.GetByte()
			c.setRTT(m.GetShort())
			c.ResetTimeout()
			_, _ = c.Send(createHeader(headerHeartbeat).AddByte(id))
		}
	case headerDisconnect:
		s.remove(c, Disconnected)
	case headerWelcome:
		if c.IsPending() && m.GetUShort() == c.ID {
			c.state = stateConnected
			c.ResetTimeout()
			_ = s.SendToAll(createHeader(headerClientConnected).AddUShort(c.ID), c.ID)
			if s.ClientConnected != nil {
				s.ClientConnected(c)
			}
		}
	}
}
