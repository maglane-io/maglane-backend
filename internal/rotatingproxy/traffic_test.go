package rotatingproxy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"maglane/internal/api/dto"
	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/rotatortraffic"
	testdb "maglane/internal/testkit/db"
)

type trafficFixture struct {
	db       *gorm.DB
	recorder *rotatortraffic.Recorder
	rotator  domain.RotatingProxy
}

func newTrafficFixture(t *testing.T) *trafficFixture {
	t.Helper()
	get, connect, managed := getNextRotatingProxyFunc, connectThroughUpstreamFunc, recordManagedTrafficFunc
	timeout, limit := upstreamTimeout, maxRequestBodyBytes
	t.Cleanup(func() {
		getNextRotatingProxyFunc, connectThroughUpstreamFunc, recordManagedTrafficFunc = get, connect, managed
		upstreamTimeout, maxRequestBodyBytes = timeout, limit
	})
	recordManagedTrafficFunc = func(uint, uint64, uint64) {}
	selectRoute("socks5", nil)
	db := testdb.OpenSQLite(t)
	return &trafficFixture{db: db, recorder: rotatortraffic.NewRecorder(rotatortraffic.NewStore(db)), rotator: domain.RotatingProxy{ID: 42, WorkspaceID: 7}}
}

func selectRoute(protocol string, err error) {
	getNextRotatingProxyFunc = func(uint, uint64) (*dto.RotatingProxyNext, error) {
		if err != nil {
			return nil, err
		}
		return &dto.RotatingProxyNext{ProxyID: 1, IP: "192.0.2.10", Port: 8080, Protocol: protocol}, nil
	}
}

func connectWith(conn net.Conn, err error) {
	connectThroughUpstreamFunc = func(string, *dto.RotatingProxyNext) (net.Conn, error) { return conn, err }
}

// recorded returns everything recorded, with the latency bands checked against
// the successes and cleared.
func (f *trafficFixture) recorded(t *testing.T) (http, tunnel domain.RotatorTrafficCounts) {
	t.Helper()
	if err := f.recorder.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	var rows []domain.RotatorTraffic
	if err := f.db.Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.RotatorID != 42 || row.WorkspaceID != 7 {
			t.Fatalf("recorded for rotator %d in workspace %d", row.RotatorID, row.WorkspaceID)
		}
		if row.Kind == domain.RotatorTrafficHTTP {
			http.Add(row.RotatorTrafficCounts)
		} else {
			tunnel.Add(row.RotatorTrafficCounts)
		}
	}
	for _, counts := range []*domain.RotatorTrafficCounts{&http, &tunnel} {
		if bands := counts.Le100 + counts.Le250 + counts.Le500 + counts.Le1000 + counts.Le2500 + counts.Le5000 + counts.Le10000 + counts.Gt10000; bands != counts.Succeeded {
			t.Fatalf("%d latencies for %d successes", bands, counts.Succeeded)
		}
		counts.Le100, counts.Le250, counts.Le500, counts.Le1000, counts.Le2500, counts.Le5000, counts.Le10000, counts.Gt10000 = 0, 0, 0, 0, 0, 0, 0, 0
	}
	return http, tunnel
}

func expect(t *testing.T, got, want domain.RotatorTrafficCounts) {
	t.Helper()
	if got != want {
		t.Fatalf("recorded %+v, want %+v", got, want)
	}
}

// answeringUpstream is an upstream connection that reads one request and
// answers it.
func answeringUpstream(response string) net.Conn {
	server, remote := net.Pipe()
	go func() {
		defer remote.Close()
		request, err := http.ReadRequest(bufio.NewReader(remote))
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, request.Body)
		_, _ = io.WriteString(remote, response)
	}()
	return server
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

type cutOffWriter struct{ http.ResponseWriter }

func (cutOffWriter) Write([]byte) (int, error) { return 0, errors.New("client left") }

func TestHTTPRequestsRecordOneOutcome(t *testing.T) {
	const ok = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\npong"
	get := func() *http.Request { return httptest.NewRequest(http.MethodGet, "http://example.com/", nil) }
	for _, test := range []struct {
		name string
		run  func(h *proxyHandler, w http.ResponseWriter)
		want domain.RotatorTrafficCounts
	}{
		{"answered", func(h *proxyHandler, w http.ResponseWriter) {
			connectWith(answeringUpstream(ok), nil)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{Succeeded: 1, Bytes: 4}},
		{"answered with a body", func(h *proxyHandler, w http.ResponseWriter) {
			connectWith(answeringUpstream(ok), nil)
			h.handleHTTP(w, httptest.NewRequest(http.MethodPost, "http://example.com/", strings.NewReader("ping!")))
		}, domain.RotatorTrafficCounts{Succeeded: 1, Bytes: 9}},
		{"answered 407", func(h *proxyHandler, w http.ResponseWriter) {
			connectWith(answeringUpstream("HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n"), nil)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{Succeeded: 1, HTTP4xx: 1}},
		{"answered 502", func(h *proxyHandler, w http.ResponseWriter) {
			connectWith(answeringUpstream("HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n"), nil)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{Succeeded: 1, HTTP5xx: 1}},
		{"client leaves during the answer", func(h *proxyHandler, w http.ResponseWriter) {
			connectWith(answeringUpstream(ok), nil)
			h.handleHTTP(cutOffWriter{w}, get())
		}, domain.RotatorTrafficCounts{Succeeded: 1}},
		{"no eligible route", func(h *proxyHandler, w http.ResponseWriter) {
			selectRoute("", database.ErrRotatingProxyNoAliveProxies)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{NoProxy: 1}},
		{"selection fails", func(h *proxyHandler, w http.ResponseWriter) {
			selectRoute("", context.DeadlineExceeded)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{InternalFailed: 1}},
		{"unsupported upstream protocol", func(h *proxyHandler, w http.ResponseWriter) {
			selectRoute("ftp", nil)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{InternalFailed: 1}},
		{"request cannot be built", func(h *proxyHandler, w http.ResponseWriter) {
			request := get()
			request.Method = "BAD METHOD"
			h.handleHTTP(w, request)
		}, domain.RotatorTrafficCounts{InternalFailed: 1}},
		{"connection refused", func(h *proxyHandler, w http.ResponseWriter) {
			connectWith(nil, io.EOF)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{UpstreamFailed: 1}},
		{"connect times out", func(h *proxyHandler, w http.ResponseWriter) {
			connectWith(nil, os.ErrDeadlineExceeded)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{TimedOut: 1}},
		{"no answer in time", func(h *proxyHandler, w http.ResponseWriter) {
			upstreamTimeout = 30 * time.Millisecond
			server, remote := net.Pipe()
			defer remote.Close()
			connectWith(server, nil)
			h.handleHTTP(w, get())
		}, domain.RotatorTrafficCounts{TimedOut: 1}},
		{"client leaves before the answer", func(h *proxyHandler, w http.ResponseWriter) {
			ctx, cancel := context.WithCancel(context.Background())
			connectThroughUpstreamFunc = func(string, *dto.RotatingProxyNext) (net.Conn, error) {
				cancel()
				return nil, io.EOF
			}
			h.handleHTTP(w, get().WithContext(ctx))
		}, domain.RotatorTrafficCounts{Cancelled: 1}},
		{"body too large", func(h *proxyHandler, w http.ResponseWriter) {
			maxRequestBodyBytes = 2
			h.handleHTTP(w, httptest.NewRequest(http.MethodPost, "http://example.com/", strings.NewReader("ping!")))
		}, domain.RotatorTrafficCounts{}},
		{"body of unknown length too large", func(h *proxyHandler, w http.ResponseWriter) {
			maxRequestBodyBytes = 2
			request := httptest.NewRequest(http.MethodPost, "http://example.com/", strings.NewReader("ping!"))
			request.ContentLength = -1
			h.handleHTTP(w, request)
		}, domain.RotatorTrafficCounts{}},
		{"body breaks off while it is sent", func(h *proxyHandler, w http.ResponseWriter) {
			connectWith(answeringUpstream(ok), nil)
			request := httptest.NewRequest(http.MethodPost, "http://example.com/", io.MultiReader(strings.NewReader("pi"), failingReader{io.ErrUnexpectedEOF}))
			request.ContentLength = 5
			h.handleHTTP(w, request)
		}, domain.RotatorTrafficCounts{Bytes: 2}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newTrafficFixture(t)
			test.run(&proxyHandler{rotator: f.rotator, traffic: f.recorder}, httptest.NewRecorder())
			got, tunnel := f.recorded(t)
			expect(t, got, test.want)
			expect(t, tunnel, domain.RotatorTrafficCounts{})
		})
	}
}

// The upstream answers before it read the whole upload. The transport then
// keeps reading the body while the handler finishes.
func TestEarlyAnswerDuringAnUploadIsASuccess(t *testing.T) {
	f := newTrafficFixture(t)
	server, remote := net.Pipe()
	// Closing it with the answer would break the upload, and the transport
	// may then report the failed write instead of the answer.
	defer remote.Close()
	go func() {
		if _, err := http.ReadRequest(bufio.NewReader(remote)); err == nil {
			_, _ = io.WriteString(remote, "HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		}
	}()
	connectWith(server, nil)
	handler := &proxyHandler{rotator: f.rotator, traffic: f.recorder}
	handler.handleHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "http://example.com/", bytes.NewReader(make([]byte, 4<<20))))
	got, _ := f.recorded(t)
	got.Bytes = 0
	expect(t, got, domain.RotatorTrafficCounts{Succeeded: 1, HTTP4xx: 1})
}

func TestTunnelsRecordOneOutcome(t *testing.T) {
	// Each entry opens a tunnel to example.com:443 and returns once the
	// listener has answered; the reply is discarded.
	protocols := map[string]func(f *trafficFixture, connections *rotatorConnections, server, client net.Conn) error{
		"connect": func(f *trafficFixture, connections *rotatorConnections, server, client net.Conn) error {
			request := httptest.NewRequest(http.MethodConnect, "http://example.com:443", nil)
			request.Host = "example.com:443"
			go (&proxyHandler{rotator: f.rotator, connections: connections, traffic: f.recorder}).handleConnect(newMockHijackResponseWriter(server), request)
			return nil
		},
		"socks5": func(f *trafficFixture, connections *rotatorConnections, server, client net.Conn) error {
			go (&socksProxyHandler{rotator: f.rotator, connections: connections, traffic: f.recorder}).handleSocks5(server)
			if _, err := client.Write([]byte{5, 2, 2, 0}); err != nil {
				return err
			}
			var reply [2]byte
			if _, err := io.ReadFull(client, reply[:]); err != nil {
				return err
			}
			if reply != [2]byte{5, 0} {
				return errors.New("expected SOCKS5 to prefer no authentication")
			}
			_, err := client.Write(append(append([]byte{5, 1, 0, 3, 11}, "example.com"...), 1, 187))
			return err
		},
		"socks4": func(f *trafficFixture, connections *rotatorConnections, server, client net.Conn) error {
			go (&socksProxyHandler{rotator: f.rotator, connections: connections, traffic: f.recorder}).handleSocks4(server)
			_, err := client.Write([]byte{4, 1, 1, 187, 192, 0, 2, 1, 0})
			return err
		},
	}
	successReply := map[string]int{"connect": len(connectEstablishedResponse), "socks5": 10, "socks4": 8}

	for protocol, open := range protocols {
		for _, test := range []struct {
			name    string
			prepare func(connections *rotatorConnections) (upstream net.Conn)
			leave   bool
			want    domain.RotatorTrafficCounts
		}{
			{"opened", func(*rotatorConnections) net.Conn {
				server, upstream := net.Pipe()
				connectWith(server, nil)
				return upstream
			}, false, domain.RotatorTrafficCounts{Succeeded: 1, Bytes: 8}},
			{"no eligible route", func(*rotatorConnections) net.Conn {
				selectRoute("", database.ErrRotatingProxyNoAliveProxies)
				return nil
			}, false, domain.RotatorTrafficCounts{NoProxy: 1}},
			{"selection fails", func(*rotatorConnections) net.Conn {
				selectRoute("", errors.New("database is gone"))
				return nil
			}, false, domain.RotatorTrafficCounts{InternalFailed: 1}},
			{"unsupported upstream protocol", func(*rotatorConnections) net.Conn {
				selectRoute("ftp", nil)
				return nil
			}, false, domain.RotatorTrafficCounts{InternalFailed: 1}},
			{"refused", func(*rotatorConnections) net.Conn {
				connectWith(nil, errors.New("upstream returned status 407"))
				return nil
			}, false, domain.RotatorTrafficCounts{UpstreamFailed: 1}},
			{"times out", func(*rotatorConnections) net.Conn {
				connectWith(nil, os.ErrDeadlineExceeded)
				return nil
			}, false, domain.RotatorTrafficCounts{TimedOut: 1}},
			{"listener stops during the connect", func(connections *rotatorConnections) net.Conn {
				connectThroughUpstreamFunc = func(string, *dto.RotatingProxyNext) (net.Conn, error) {
					connections.stop()
					return nil, net.ErrClosed
				}
				return nil
			}, false, domain.RotatorTrafficCounts{Cancelled: 1}},
			{"client leaves before the reply", func(*rotatorConnections) net.Conn {
				server, upstream := net.Pipe()
				connectWith(server, nil)
				return upstream
			}, true, domain.RotatorTrafficCounts{Cancelled: 1}},
		} {
			t.Run(protocol+"/"+test.name, func(t *testing.T) {
				f := newTrafficFixture(t)
				connections := newRotatorConnections()
				upstream := test.prepare(connections)
				if test.leave {
					// Leave once the listener selects a route: the
					// request is in, the reply is not yet out.
					selected := getNextRotatingProxyFunc
					server, client := net.Pipe()
					getNextRotatingProxyFunc = func(workspace uint, rotator uint64) (*dto.RotatingProxyNext, error) {
						_ = client.Close()
						return selected(workspace, rotator)
					}
					_ = open(f, connections, server, client)
				} else {
					server, client := net.Pipe()
					defer client.Close()
					if err := open(f, connections, server, client); err != nil {
						t.Fatal(err)
					}
					if upstream != nil {
						if _, err := io.ReadFull(client, make([]byte, successReply[protocol])); err != nil {
							t.Fatal(err)
						}
						exchange(t, client, upstream)
						exchange(t, upstream, client)
						_ = upstream.Close()
					} else {
						_, _ = io.Copy(io.Discard, client)
					}
				}
				deadline := time.Now().Add(2 * time.Second)
				for {
					http, tunnel := f.recorded(t)
					if tunnel == test.want {
						expect(t, http, domain.RotatorTrafficCounts{})
						break
					}
					if time.Now().After(deadline) {
						expect(t, tunnel, test.want)
					}
					time.Sleep(5 * time.Millisecond)
				}
			})
		}
	}
}

func exchange(t *testing.T, from, to net.Conn) {
	t.Helper()
	if _, err := from.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(to, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
}

// Requests that never reach the rotation are not traffic.
func TestRejectedClientsRecordNothing(t *testing.T) {
	f := newTrafficFixture(t)
	f.rotator.AuthRequired, f.rotator.AuthUsername, f.rotator.AuthPassword = true, "user", "pass"
	handler := &proxyHandler{rotator: f.rotator, traffic: f.recorder}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "http://example.com/", nil))
	if response.Code != http.StatusProxyAuthRequired {
		t.Fatalf("status = %d", response.Code)
	}
	http, tunnel := f.recorded(t)
	expect(t, http, domain.RotatorTrafficCounts{})
	expect(t, tunnel, domain.RotatorTrafficCounts{})
}

func TestManagerGivesListenersTheRecorder(t *testing.T) {
	f := newTrafficFixture(t)
	t.Setenv("ROTATING_PROXY_PORT_START", "1")
	t.Setenv("ROTATING_PROXY_PORT_END", "65535")
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probe.Addr().(*net.TCPAddr).Port
	_ = probe.Close()
	selectRoute("", database.ErrRotatingProxyNoAliveProxies)

	manager := NewManager()
	t.Cleanup(manager.StopAll)
	manager.RecordTraffic(f.recorder)
	f.rotator.ListenPort, f.rotator.Protocol = uint16(port), domain.Protocol{Name: "http"}
	if err := manager.startServer(f.rotator); err != nil {
		t.Skipf("listener could not start: %v", err)
	}
	client, err := net.Dial("tcp", manager.servers[42].listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	_, _ = io.WriteString(client, "GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n")
	_, _ = io.Copy(io.Discard, client)
	got, _ := f.recorded(t)
	expect(t, got, domain.RotatorTrafficCounts{NoProxy: 1})
}
