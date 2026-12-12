package broker

import (
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/mochi-mqtt/server/v2/listeners"
)

// listener tracks raw sockets from Accept, before Mochi can identify a client.
type listener struct {
	// cfg holds the endpoint and optional TLS settings.
	cfg listeners.Config
	// tcp accepts downstream connections.
	tcp net.Listener
	// log identifies this listener in connection diagnostics.
	log *slog.Logger
	// mu serializes socket registration with shutdown.
	mu sync.Mutex
	// sockets is nil once shutdown starts.
	sockets map[net.Conn]struct{}
	// clients includes callbacks not yet counted by Mochi's client wait group.
	clients sync.WaitGroup
}

// ID identifies the listener to Mochi.
func (l *listener) ID() string { return l.cfg.ID }

// Protocol reports the downstream transport.
func (l *listener) Protocol() string { return l.cfg.Type }

// Address returns the bound address, including any dynamically assigned port.
func (l *listener) Address() string { return l.tcp.Addr().String() }

// Init binds the listener when Mochi registers it.
func (l *listener) Init(log *slog.Logger) error {
	// tcp is the socket shared by plain and TLS accept paths.
	tcp, err := net.Listen("tcp", l.cfg.Address)
	if err != nil {
		return err
	}
	l.tcp = tcp
	l.log = log
	l.sockets = make(map[net.Conn]struct{})
	return nil
}

// Serve registers each socket before handing its entire session to Mochi.
func (l *listener) Serve(establish listeners.EstablishFn) {
	for {
		// raw lets shutdown interrupt even a blocked TLS handshake or close alert.
		raw, err := l.tcp.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				l.log.Error("Cannot accept MQTT connections; stopping listener", "address", l.Address(), "error", err)
			}
			return
		}
		// Mochi replaces this TLS and CONNECT deadline with the client's
		// keepalive deadline (or clears it) after CONNECT.
		if err := raw.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			_ = raw.Close()
			l.log.Warn("Cannot set MQTT handshake deadline; closed connection", "remote", raw.RemoteAddr(), "error", err)
			continue
		}
		l.mu.Lock()
		if l.sockets == nil {
			l.mu.Unlock()
			_ = raw.Close()
			return
		}
		l.sockets[raw] = struct{}{}
		l.clients.Go(func() {
			// conn uses the configured transport for MQTT traffic.
			conn := raw
			if l.cfg.TLSConfig != nil {
				conn = tls.Server(raw, l.cfg.TLSConfig)
			}
			if err := establish(l.ID(), conn); err != nil && !errors.Is(err, net.ErrClosed) {
				l.log.Warn("MQTT session ended; closed connection", "remote", raw.RemoteAddr(), "error", err)
			}
			l.mu.Lock()
			delete(l.sockets, raw)
			l.mu.Unlock()
		})
		l.mu.Unlock()
	}
}

// Close lets Mochi disconnect clients before joining all accepted sessions.
func (l *listener) Close(closeClients listeners.CloseFn) {
	_ = l.tcp.Close()
	closeClients(l.ID())
	l.interrupt()
	l.clients.Wait()
}

// interrupt also closes sockets waiting for TLS, CONNECT or a blocked write.
func (l *listener) interrupt() {
	l.mu.Lock()
	// Only the first caller takes ownership of the sockets.
	sockets := l.sockets
	l.sockets = nil
	l.mu.Unlock()
	// Close the TCP socket beneath either transport.
	for raw := range sockets {
		_ = raw.Close()
	}
}
