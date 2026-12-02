package riptide

import (
	"fmt"
	"testing"
	"time"
)

func TestUDPHandshakeAndReliableMessage(t *testing.T) {
	testHandshakeAndReliableMessage(t, false)
}

func TestTCPHandshakeAndReliableMessage(t *testing.T) {
	testHandshakeAndReliableMessage(t, true)
}

func TestUDPNotifyAndUnreliable(t *testing.T) {
	server := NewServer()
	if err := server.Start(0, 1); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	client := NewClient()
	if err := client.Connect(fmt.Sprintf("127.0.0.1:%d", server.Port)); err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect()
	var notify, unreliable string
	server.ClientConnected = func(c *Connection) { c.NotifyReceived = func(m *Message) { notify = m.GetString() } }
	server.MessageReceived = func(_ *Connection, id uint16, m *Message) {
		if id == 5 {
			unreliable = m.GetString()
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for !client.IsConnected() && time.Now().Before(deadline) {
		_ = server.Update()
		_ = client.Update()
	}
	if !client.IsConnected() {
		t.Fatal("handshake timed out")
	}
	if _, err := client.Send(CreateMessage(Notify).AddString("notify")); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Send(CreateMessageWithID(Unreliable, 5).AddString("unreliable")); err != nil {
		t.Fatal(err)
	}
	for (notify == "" || unreliable == "") && time.Now().Before(deadline) {
		_ = server.Update()
		_ = client.Update()
	}
	if notify != "notify" || unreliable != "unreliable" {
		t.Fatalf("received notify=%q unreliable=%q", notify, unreliable)
	}
}

func TestUDPServerFullRejects(t *testing.T) {
	server := NewServer()
	if err := server.Start(0, 0); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	client := NewClient()
	var reason RejectReason
	client.ConnectionFailed = func(r RejectReason, _ *Message) { reason = r }
	if err := client.Connect(fmt.Sprintf("127.0.0.1:%d", server.Port)); err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect()
	deadline := time.Now().Add(time.Second)
	for reason == 0 && time.Now().Before(deadline) {
		_ = server.Update()
		_ = client.Update()
	}
	if reason != ServerFull {
		t.Fatalf("reject reason = %d, want %d", reason, ServerFull)
	}
}

func testHandshakeAndReliableMessage(t *testing.T, tcp bool) {
	server := NewServer()
	if tcp {
		server = NewTCPServer()
	}
	if err := server.Start(0, 2); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	client := NewClient()
	if tcp {
		client = NewTCPClient()
	}
	if err := client.Connect(fmt.Sprintf("127.0.0.1:%d", server.Port)); err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect()
	var got string
	server.MessageReceived = func(_ *Connection, id uint16, m *Message) {
		if id == 42 {
			got = m.GetString()
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for !client.IsConnected() && time.Now().Before(deadline) {
		if err := server.Update(); err != nil {
			t.Fatal(err)
		}
		if err := client.Update(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if !client.IsConnected() {
		t.Fatalf("handshake timed out: client state %d, server connections %d, server clients %d", client.Connection.state, len(server.connections), len(server.clients))
	}
	if _, err := client.Send(CreateMessageWithID(Reliable, 42).AddString("hello")); err != nil {
		t.Fatal(err)
	}
	for got == "" && time.Now().Before(deadline) {
		if err := server.Update(); err != nil {
			t.Fatal(err)
		}
		if err := client.Update(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	if got != "hello" {
		t.Fatalf("received %q", got)
	}
	if len(client.Connection.pending) != 0 {
		t.Fatal("reliable message was not acknowledged")
	}
	if client.Connection.Metrics.ReliableUniques == 0 || client.Connection.Metrics.RollingReliableSends.Mean() < 1 {
		t.Fatal("reliable delivery metrics were not updated")
	}
}
