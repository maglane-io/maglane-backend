package rotatingproxy

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
)

// tunnelClients opens a tunnel to 192.0.2.1:443 through a listener. The whole
// handshake is sent in one piece; reply is the length of the listener's answers.
var tunnelClients = map[string]struct {
	handshake string
	reply     int
}{
	"http":   {"CONNECT 192.0.2.1:443 HTTP/1.1\r\nHost: 192.0.2.1:443\r\n\r\n", len(connectEstablishedResponse)},
	"socks4": {"\x04\x01\x01\xbb\xc0\x00\x02\x01user\x00", 8},
	"socks5": {"\x05\x01\x00\x05\x01\x00\x01\xc0\x00\x02\x01\x01\xbb", 2 + 10},
}

// tunnelUpstreams accepts a tunnel as an upstream proxy: read takes the
// handshake off the connection and reply is the answer that opens the tunnel.
var tunnelUpstreams = map[string]struct {
	protocol string
	read     func(io.Writer, *bufio.Reader) error
	reply    string
}{
	"http":                     {"http", readConnectRequest, "HTTP/1.1 200 Connection established\r\n\r\n"},
	"http with content length": {"http", readConnectRequest, "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n"},
	"http with chunked header": {"http", readConnectRequest, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"},
	"socks4": {"socks4", func(_ io.Writer, reader *bufio.Reader) error {
		_, err := reader.Discard(9)
		return err
	}, "\x00\x5a\x00\x00\x00\x00\x00\x00"},
	"socks5": {"socks5", func(writer io.Writer, reader *bufio.Reader) error {
		if _, err := reader.Discard(3); err != nil {
			return err
		}
		if _, err := io.WriteString(writer, "\x05\x00"); err != nil {
			return err
		}
		_, err := reader.Discard(10)
		return err
	}, "\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00"},
}

func readConnectRequest(_ io.Writer, reader *bufio.Reader) error {
	_, err := http.ReadRequest(reader)
	return err
}

type tunnelFixture struct {
	*trafficFixture
	server  *proxyServer
	client  *net.TCPConn
	managed atomic.Uint64
	served  chan error
}

// openTunnel starts a real listener and a real upstream proxy, and connects a
// client that has not sent anything yet. serve runs on the upstream's accepted
// connection.
func openTunnel(t *testing.T, listen, upstream string, serve func(net.Conn, *bufio.Reader) error) *tunnelFixture {
	t.Helper()
	f := &tunnelFixture{trafficFixture: newTrafficFixture(t), served: make(chan error, 1)}
	recordManagedTrafficFunc = func(_ uint, _, transferred uint64) { f.managed.Add(transferred) }

	remote, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })
	go func() {
		conn, err := remote.Accept()
		if err != nil {
			f.served <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		reader := bufio.NewReader(conn)
		if err := tunnelUpstreams[upstream].read(conn, reader); err != nil {
			f.served <- fmt.Errorf("upstream handshake: %w", err)
			return
		}
		f.served <- serve(conn, reader)
	}()
	getNextRotatingProxyFunc = func(uint, uint64) (*dto.RotatingProxyNext, error) {
		return &dto.RotatingProxyNext{ProxyID: 1, IP: "127.0.0.1", Port: uint16(remote.Addr().(*net.TCPAddr).Port), Protocol: tunnelUpstreams[upstream].protocol}, nil
	}

	f.rotator.Protocol = domain.Protocol{Name: listen}
	f.server = newProxyServer(f.rotator)
	f.server.traffic = f.recorder
	if err := f.server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.server.Stop)
	client, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", f.server.listener.Addr().(*net.TCPAddr).Port))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	_ = client.SetDeadline(time.Now().Add(3 * time.Second))
	f.client = client.(*net.TCPConn)
	return f
}

func (f *tunnelFixture) upstreamDone(t *testing.T) {
	t.Helper()
	if err := <-f.served; err != nil {
		t.Fatal(err)
	}
}

// transferred stops the listener and checks the bytes both traffic counters
// hold for the tunnel.
func (f *tunnelFixture) transferred(t *testing.T, want int) {
	t.Helper()
	_ = f.client.Close()
	f.server.Stop()
	if got := f.managed.Load(); got != uint64(want) {
		t.Fatalf("metered %d bytes, want %d", got, want)
	}
	_, tunnel := f.recorded(t)
	expect(t, tunnel, domain.RotatorTrafficCounts{Succeeded: 1, Bytes: int64(want)})
}

// tunnelPayload is larger than the buffer a handshake is read through, so that
// only a part of it leaves the socket together with the handshake.
func tunnelPayload(name string) []byte {
	var payload bytes.Buffer
	for line := 0; payload.Len() < 12_000; line++ {
		fmt.Fprintf(&payload, "%s %d\n", name, line)
	}
	return payload.Bytes()
}

func receive(reader io.Reader, want []byte) error {
	got := make([]byte, len(want))
	if n, err := io.ReadFull(reader, got); err != nil {
		return fmt.Errorf("received %d of %d bytes: %w", n, len(want), err)
	}
	if !bytes.Equal(got, want) {
		return errors.New("received other bytes than were sent")
	}
	return nil
}

func TestTunnelDeliversPayloadSentWithTheHandshake(t *testing.T) {
	request, greeting := tunnelPayload("request"), tunnelPayload("greeting")
	for listen, opening := range tunnelClients {
		for upstream, accepting := range tunnelUpstreams {
			t.Run(listen+" through "+upstream, func(t *testing.T) {
				f := openTunnel(t, listen, upstream, func(conn net.Conn, reader *bufio.Reader) error {
					if _, err := conn.Write(append([]byte(accepting.reply), greeting...)); err != nil {
						return err
					}
					if err := receive(reader, request); err != nil {
						return fmt.Errorf("upstream: %w", err)
					}
					if err := receive(reader, []byte("ping")); err != nil {
						return fmt.Errorf("upstream, later payload: %w", err)
					}
					_, err := io.WriteString(conn, "pong")
					return err
				})
				if _, err := f.client.Write(append([]byte(opening.handshake), request...)); err != nil {
					t.Fatal(err)
				}
				if _, err := io.ReadFull(f.client, make([]byte, opening.reply)); err != nil {
					t.Fatalf("handshake: %v", err)
				}
				if err := receive(f.client, greeting); err != nil {
					t.Fatalf("client: %v", err)
				}
				if _, err := io.WriteString(f.client, "ping"); err != nil {
					t.Fatal(err)
				}
				if err := receive(f.client, []byte("pong")); err != nil {
					t.Fatalf("client, later payload: %v", err)
				}
				f.upstreamDone(t)
				f.transferred(t, len(request)+len(greeting)+8)
			})
		}
	}
}

// A side that sends its payload with the handshake and then closes ends the
// tunnel, but only after the payload was delivered.
func TestTunnelDeliversPayloadSentBeforeTheSenderCloses(t *testing.T) {
	payload := tunnelPayload("payload")
	for listen, opening := range tunnelClients {
		t.Run(listen+"/upstream closes", func(t *testing.T) {
			f := openTunnel(t, listen, "http", func(conn net.Conn, _ *bufio.Reader) error {
				_, err := conn.Write(append([]byte(tunnelUpstreams["http"].reply), payload...))
				return err
			})
			if _, err := io.WriteString(f.client, opening.handshake); err != nil {
				t.Fatal(err)
			}
			received, err := io.ReadAll(f.client)
			if err != nil {
				t.Fatal(err)
			}
			if len(received) < opening.reply || !bytes.Equal(received[opening.reply:], payload) {
				t.Fatalf("client received %d bytes, want %d", len(received), opening.reply+len(payload))
			}
			f.upstreamDone(t)
			f.transferred(t, len(payload))
		})
		t.Run(listen+"/client closes", func(t *testing.T) {
			f := openTunnel(t, listen, "http", func(conn net.Conn, reader *bufio.Reader) error {
				if _, err := io.WriteString(conn, tunnelUpstreams["http"].reply); err != nil {
					return err
				}
				received, err := io.ReadAll(reader)
				if err == nil && !bytes.Equal(received, payload) {
					err = fmt.Errorf("upstream received %d bytes, want %d", len(received), len(payload))
				}
				return err
			})
			if _, err := f.client.Write(append([]byte(opening.handshake), payload...)); err != nil {
				t.Fatal(err)
			}
			if err := f.client.CloseWrite(); err != nil {
				t.Fatal(err)
			}
			f.upstreamDone(t)
			f.transferred(t, len(payload))
		})
	}
}

// A successful CONNECT answer has no body. Waiting for one that its headers
// declare stalls the tunnel and then takes its first bytes.
func TestTunnelIgnoresTheDeclaredBodyOfAConnectAnswer(t *testing.T) {
	for _, upstream := range []string{"http with content length", "http with chunked header"} {
		t.Run(upstream, func(t *testing.T) {
			f := openTunnel(t, "http", upstream, func(conn net.Conn, reader *bufio.Reader) error {
				if _, err := io.WriteString(conn, tunnelUpstreams[upstream].reply); err != nil {
					return err
				}
				if err := receive(reader, []byte("ping")); err != nil {
					return fmt.Errorf("upstream: %w", err)
				}
				_, err := io.WriteString(conn, "pong")
				return err
			})
			if _, err := io.WriteString(f.client, tunnelClients["http"].handshake); err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(f.client, make([]byte, tunnelClients["http"].reply)); err != nil {
				t.Fatalf("handshake: %v", err)
			}
			if _, err := io.WriteString(f.client, "ping"); err != nil {
				t.Fatal(err)
			}
			if err := receive(f.client, []byte("pong")); err != nil {
				t.Fatalf("client: %v", err)
			}
			f.upstreamDone(t)
			f.transferred(t, 8)
		})
	}
}

// Sockets are copied to each other without passing through the process, which a
// wrapper would prevent.
func TestTunnelWithoutEarlyPayloadKeepsItsSocket(t *testing.T) {
	socket, peer := net.Pipe()
	defer socket.Close()
	defer peer.Close()
	go func() { _, _ = io.WriteString(peer, "handshake") }()
	reader := bufio.NewReader(socket)
	if err := receive(reader, []byte("handshake")); err != nil {
		t.Fatal(err)
	}
	if got := withEarlyPayload(socket, reader); got != socket {
		t.Fatalf("tunnel uses %T instead of its socket", got)
	}
}
