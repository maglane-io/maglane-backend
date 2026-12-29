package rotatingproxy

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"

	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
)

// storedRotator stores one rotator on a port that the returned socket holds
// until the test closes it.
func storedRotator(t *testing.T, transport string) (*Manager, domain.RotatingProxy, io.Closer) {
	t.Helper()
	f := newTrafficFixture(t)
	selectRoute("", database.ErrRotatingProxyNoAliveProxies)
	t.Setenv("ROTATING_PROXY_PORT_START", "1")
	t.Setenv("ROTATING_PROXY_PORT_END", "65535")
	certPath, keyPath := createSelfSignedRotatorTLSFiles(t, t.TempDir())
	t.Setenv(envRotatingProxyHTTP3TLSCertFile, certPath)
	t.Setenv(envRotatingProxyHTTP3TLSKeyFile, keyPath)
	previous := pg.DB
	pg.DB = f.db
	t.Cleanup(func() { pg.DB = previous })

	var blocker io.Closer
	var port int
	if transport == "tcp" {
		listener, err := net.Listen("tcp", ":0")
		if err != nil {
			t.Fatal(err)
		}
		blocker, port = listener, listener.Addr().(*net.TCPAddr).Port
	} else {
		socket, err := net.ListenPacket("udp", ":0")
		if err != nil {
			t.Fatal(err)
		}
		blocker, port = socket, socket.LocalAddr().(*net.UDPAddr).Port
	}
	t.Cleanup(func() { _ = blocker.Close() })
	protocol := domain.Protocol{Name: "http"}
	if err := f.db.Create(&protocol).Error; err != nil {
		t.Fatal(err)
	}
	rotator := domain.RotatingProxy{
		WorkspaceID: 7, Name: "rotator", ProtocolID: protocol.ID, ListenTransportProtocol: transport,
		ListenPort: uint16(port),
	}
	if err := f.db.Create(&rotator).Error; err != nil {
		t.Fatal(err)
	}
	rotator.Protocol = protocol
	manager := NewManager()
	t.Cleanup(manager.StopAll)
	return manager, rotator, blocker
}

func (m *Manager) registered(id uint64) *proxyServer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.servers[id]
}

// expectServing sends one request through the listener, which answers that its
// rotation is empty.
func expectServing(t *testing.T, rotator domain.RotatingProxy) {
	t.Helper()
	scheme, client := "http", &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	if rotator.ListenTransportProtocol != "tcp" {
		transport := &http3.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
		defer transport.Close()
		scheme, client.Transport = "https", transport
	}
	response, err := client.Get(fmt.Sprintf("%s://127.0.0.1:%d/", scheme, rotator.ListenPort))
	if err != nil {
		t.Fatalf("listener does not answer: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusBadGateway)
	}
}

func TestHTTP3ListenerOnABusyPortFailsAndIsRetried(t *testing.T) {
	for _, transport := range []string{"http3", "quic"} {
		t.Run(transport, func(t *testing.T) {
			manager, rotator, blocker := storedRotator(t, transport)
			if err := manager.Add(rotator.ID); err == nil {
				t.Error("Add reports success on a busy port")
			}
			manager.Reconcile()
			if manager.registered(rotator.ID) != nil {
				t.Error("a listener without a port is registered")
			}
			if err := blocker.Close(); err != nil {
				t.Fatal(err)
			}
			manager.Reconcile()
			expectServing(t, rotator)
		})
	}
}

func TestFailedListenerIsStartedAgain(t *testing.T) {
	for transport, fail := range map[string]func(*proxyServer) error{
		"http3": func(server *proxyServer) error { return server.packetConn.Close() },
		"tcp":   func(server *proxyServer) error { return server.listener.Close() },
	} {
		t.Run(transport, func(t *testing.T) {
			manager, rotator, blocker := storedRotator(t, transport)
			_ = blocker.Close()
			if err := manager.Add(rotator.ID); err != nil {
				t.Fatal(err)
			}
			expectServing(t, rotator)
			failed := manager.registered(rotator.ID)
			if err := fail(failed); err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(2 * time.Second); manager.registered(rotator.ID) != nil; {
				if time.Now().After(deadline) {
					t.Fatal("the failed listener is still registered")
				}
				time.Sleep(time.Millisecond)
			}
			if failed.connections.ctx.Err() == nil {
				t.Error("the failed listener was not stopped")
			}
			manager.Reconcile()
			expectServing(t, rotator)
		})
	}
}

// A restart takes over the port of the running listener, also while a client is
// connected to it.
func TestHTTP3ListenerHandsItsPortToAReplacement(t *testing.T) {
	manager, rotator, blocker := storedRotator(t, "http3")
	_ = blocker.Close()
	if err := manager.Add(rotator.ID); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		client, err := quic.DialAddr(ctx, fmt.Sprintf("127.0.0.1:%d", rotator.ListenPort),
			&tls.Config{InsecureSkipVerify: true, NextProtos: []string{http3.NextProtoH3}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		replaced := manager.registered(rotator.ID)
		if err := manager.Add(rotator.ID); err != nil {
			t.Fatalf("replacement: %v", err)
		}
		select {
		case <-client.Context().Done():
		case <-ctx.Done():
			t.Fatal("the stopped listener did not close its client")
		}
		replacement := manager.registered(rotator.ID)
		if replacement == nil || replacement == replaced {
			t.Fatal("the listener was not replaced")
		}
		// A late failure of the old listener must not touch the new one.
		manager.unregister(replaced)
		if manager.registered(rotator.ID) != replacement {
			t.Fatal("the replaced listener unregistered its replacement")
		}
		expectServing(t, rotator)
	}
	manager.Remove(rotator.ID)
	free, err := net.ListenPacket("udp", fmt.Sprintf(":%d", rotator.ListenPort))
	if err != nil {
		t.Fatalf("a removed listener keeps its port: %v", err)
	}
	_ = free.Close()
}

func TestFailingListenerRacesWithItsRemoval(t *testing.T) {
	manager, rotator, blocker := storedRotator(t, "http3")
	_ = blocker.Close()
	for round := range 30 {
		if err := manager.Add(rotator.ID); err != nil {
			t.Fatal(err)
		}
		failing := manager.registered(rotator.ID)
		interfere := []func(){
			func() { manager.Remove(rotator.ID) },
			func() { _ = manager.Add(rotator.ID) },
			manager.StopAll,
			manager.Reconcile,
		}[round%4]
		var running sync.WaitGroup
		running.Go(func() { _ = failing.packetConn.Close() })
		running.Go(interfere)
		running.Wait()
		// Whatever won, the next reconciliation leaves a working listener.
		for deadline := time.Now().Add(2 * time.Second); manager.registered(rotator.ID) == failing; {
			if time.Now().After(deadline) {
				t.Fatal("the failed listener is still registered")
			}
			time.Sleep(time.Millisecond)
		}
		manager.Reconcile()
		expectServing(t, rotator)
	}
}
