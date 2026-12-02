# Riptide-GO

A Go networking package based on [Riptide Networking](https://github.com/RiptideNetworking/Riptide), with UDP and TCP clients and servers and a compatible packet format. The package name is `riptide`.

Requires Go 1.22 or newer. The library and documentation generator use only the Go standard library; no .NET or Unity installation is needed.

## Install

```sh
go get github.com/lbarcl/Riptide-GO
```

## UDP server

Run this program first. It listens on port 7777 and echoes message 1 back to its sender.

```go
package main

import (
    "log"
    "time"

    riptide "github.com/lbarcl/Riptide-GO"
)

func main() {
    server := riptide.NewServer()
    server.Handlers[1] = func(clientID uint16, message *riptide.Message) {
        reply := riptide.CreateMessageWithID(riptide.Reliable, 1).
            AddString(message.GetString())
        if _, err := server.Send(reply, clientID); err != nil {
            log.Print(err)
        }
    }
    if err := server.Start(7777, 16); err != nil {
        log.Print(err)
        return
    }
    defer server.Stop()

    ticker := time.NewTicker(10 * time.Millisecond)
    defer ticker.Stop()
    for range ticker.C {
        if err := server.Update(); err != nil {
            log.Print(err)
            return
        }
    }
}
```

## UDP client

Run this in a separate program. It connects, sends a message, and prints the reply.

```go
package main

import (
    "log"
    "time"

    riptide "github.com/lbarcl/Riptide-GO"
)

func main() {
    client := riptide.NewClient()
    client.Connected = func() {
        message := riptide.CreateMessageWithID(riptide.Reliable, 1).
            AddString("hello from Go")
        if _, err := client.Send(message); err != nil {
            log.Print(err)
        }
    }
    client.Handlers[1] = func(message *riptide.Message) {
        log.Print(message.GetString())
    }
    done := false
    client.ConnectionFailed = func(reason riptide.RejectReason, _ *riptide.Message) {
        log.Printf("connection failed: %d", reason)
        done = true
    }
    client.Disconnected = func(reason riptide.DisconnectReason, _ *riptide.Message) {
        log.Printf("disconnected: %d", reason)
        done = true
    }
    if err := client.Connect("127.0.0.1:7777"); err != nil {
        log.Print(err)
        return
    }
    defer client.Disconnect()

    ticker := time.NewTicker(10 * time.Millisecond)
    defer ticker.Stop()
    for !done {
        <-ticker.C
        if err := client.Update(); err != nil {
            log.Print(err)
            return
        }
    }
}
```

For TCP, use `NewTCPServer()` and `NewTCPClient()` with the same API. Both ends must use the same transport.

## Messages and connection behavior

Call `Update()` regularly on every running peer. It processes received packets, callbacks, heartbeats, and reliable retransmissions. Use each peer and its connections from one goroutine, including calls to `Send` and `Update`.

| Send mode | Behavior | Receive path |
| --- | --- | --- |
| `Unreliable` | No delivery or ordering guarantee | `Handlers` or `MessageReceived` |
| `Reliable` | Delivery through acknowledgements and retries while the connection remains viable; no ordering guarantee | `Handlers` or `MessageReceived` |
| `Notify` | Ordered delivery of packets that arrive; packets can be lost | `Connection.NotifyReceived` |

Use `CreateMessageWithID(mode, id)` for reliable and unreliable user messages. Use `CreateMessage(Notify)` for notify payloads, which do not have a built-in message ID. Notify delivery and loss callbacks use acknowledgements carried by notify packets from the other peer, so they depend on traffic in both directions.

Typed `Add`/`Get` methods cover integers, floats, booleans, strings, arrays, varints, and `MessageSerializable` values. Read values in the same order and with the same types used to write them. `Send` returns a sequence ID and an error; the ID is zero for unreliable messages.

Messages are managed by Go's garbage collector. `Release()` is retained as a no-op for callers migrating from C#. Callback fields and the `Handlers` map replace C# events and reflection-based handler attributes. `MessageReceived` runs before a registered handler and shares its message read cursor; avoid reading the same payload in both.

Use `Create()` for headerless connection, rejection, or disconnection data. `Server.HandleConnection`, `Accept`, and `Reject` support custom acceptance decisions. `MessageRelayFilter` selects messages to forward to other clients. Each connection exposes `Metrics`, RTT values in milliseconds, and timeout settings as `time.Duration`.

The default maximum payload size is 1225 bytes. Call `SetMaxPayloadSize(bytes)` before starting any peer to change it. Configure peers consistently when exchanging larger messages.

## Compatibility and validation

The port targets the Riptide 2.2.1 source used to build it. Live interoperability checks exchanged reliable messages between Go and C# in both client/server pairings over UDP and TCP. Notify payloads were also exchanged in both directions over UDP. These checks do not establish complete behavioral parity under packet loss, reordering, or high load.

The Go API uses explicit constructors, callback functions, and returned errors. C# reflection attributes and custom transport injection are not mapped. Original C# projects and demos are not part of this repository.

```sh
go test ./...
go vet ./...
```

The network tests open local UDP and TCP sockets.

## Documentation site

Generate the static API site from the repository root:

```sh
go run ./cmd/docs -out site
```

Open `site/index.html` in a browser. The site includes the exported Go API generated by `go doc -all .` and links to this usage guide. Generated files are ignored by Git.

The **Test Go and Publish Documentation** workflow runs tests, vets the Go packages, builds the site, and publishes it to `gh-pages` on pushes to `main` or a manual run from `main`. GitHub Pages should serve the root of the `gh-pages` branch. The previous Unity packaging and activation workflows have been removed.

## License

MIT; see [LICENSE.md](LICENSE.md). Original Riptide Networking copyright and attribution are preserved.
