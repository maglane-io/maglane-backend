package geolite

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"

	"maglane/internal/config"

	"github.com/charmbracelet/log"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func useDownloadTransport(t *testing.T, transport roundTripFunc) {
	t.Helper()
	original := httpClient
	httpClient = &http.Client{Transport: transport}
	t.Cleanup(func() { httpClient = original })
}

func downloadResponse(req *http.Request, status int, header http.Header, body []byte) *http.Response {
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(bytes.NewReader(body)), Request: req}
}

func TestFailedGeoLiteDownloadLogsNoSecrets(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	const signedURL = "https://storage.example.test/GeoLite2-ASN.tar.gz?X-Amz-Signature=signed-secret"
	redirect := func(req *http.Request, location string) *http.Response {
		return downloadResponse(req, http.StatusFound, http.Header{"Location": {location}}, nil)
	}
	for _, tt := range []struct {
		name      string
		apiKey    string
		transport roundTripFunc
		want      []string
	}{
		{"connection failure", "license-secret", func(*http.Request) (*http.Response, error) {
			return nil, refused
		}, []string{"GeoLite2-ASN", "connection refused"}},
		{"connection failure after a redirect", "license-secret", func(req *http.Request) (*http.Response, error) {
			if req.URL.Host == "storage.example.test" {
				return nil, refused
			}
			return redirect(req, signedURL), nil
		}, []string{"GeoLite2-ASN", "connection refused"}},
		{"redirect loop", "license-secret", func(req *http.Request) (*http.Response, error) {
			return redirect(req, signedURL), nil
		}, []string{"GeoLite2-ASN", "redirects"}},
		{"malformed redirect that repeats the request", "license-secret", func(req *http.Request) (*http.Response, error) {
			return redirect(req, "https://%zz/?"+req.URL.RawQuery), nil
		}, []string{"GeoLite2-ASN", "Location"}},
		{"error page that repeats the request", "license-secret", func(req *http.Request) (*http.Response, error) {
			return downloadResponse(req, http.StatusForbidden, http.Header{}, []byte("denied: "+req.URL.String())), nil
		}, []string{"GeoLite2-ASN", "403", "denied"}},
		{"key that does not fit into a URL", "license-secret\x7f", func(*http.Request) (*http.Response, error) {
			return nil, errors.New("unexpected request")
		}, []string{"GeoLite2-ASN", "invalid control character"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			withTempRuntimeWorkingDir(t)
			original := config.GetConfig()
			t.Cleanup(func() {
				if err := config.SetConfig(original); err != nil {
					t.Error(err)
				}
			})
			settings := original
			settings.Plugins.GeoLite.Enabled = true
			settings.Plugins.GeoLite.APIKey = tt.apiKey
			if err := config.SetConfig(settings); err != nil {
				t.Fatal(err)
			}
			useDownloadTransport(t, tt.transport)
			var logged bytes.Buffer
			log.SetOutput(&logged)
			t.Cleanup(func() { log.SetOutput(os.Stderr) })

			RunGeoLiteUpdate(context.Background(), "test", true)

			for _, secret := range []string{"license-secret", "signed-secret"} {
				if strings.Contains(logged.String(), secret) {
					t.Errorf("log contains %q: %s", secret, logged.String())
				}
			}
			for _, want := range append(tt.want, "GeoLite update failed") {
				if !strings.Contains(logged.String(), want) {
					t.Errorf("log does not contain %q: %s", want, logged.String())
				}
			}
		})
	}
}

func TestGeoLiteDownloadKeepsTheErrorCause(t *testing.T) {
	useDownloadTransport(t, func(*http.Request) (*http.Response, error) { return nil, context.DeadlineExceeded })
	if err := downloadEdition(context.Background(), "license-secret", downloadTargets[0]); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want the transport's cause", err)
	}
}

// MaxMind answers a download with a redirect to its storage host.
func TestGeoLiteDownloadFollowsARedirectWithoutSendingTheKey(t *testing.T) {
	t.Chdir(t.TempDir())
	database := testDatabases("Newland")[GeoLiteCountryFileName]
	var archive bytes.Buffer
	compressed := gzip.NewWriter(&archive)
	files := tar.NewWriter(compressed)
	if err := files.WriteHeader(&tar.Header{Name: "GeoLite2-Country_20261229/GeoLite2-Country.mmdb", Mode: 0o600, Size: int64(len(database))}); err != nil {
		t.Fatal(err)
	}
	if _, err := files.Write(database); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(files.Close(), compressed.Close()); err != nil {
		t.Fatal(err)
	}
	useDownloadTransport(t, func(req *http.Request) (*http.Response, error) {
		if req.URL.Host != "storage.example.test" {
			return downloadResponse(req, http.StatusFound, http.Header{"Location": {"https://storage.example.test/country.tar.gz"}}, nil), nil
		}
		for name, values := range req.Header {
			if strings.Contains(strings.Join(values, " "), "license-secret") {
				t.Errorf("the storage host received the license key in %s: %s", name, values)
			}
		}
		return downloadResponse(req, http.StatusOK, http.Header{}, archive.Bytes()), nil
	})

	if err := downloadEdition(context.Background(), "license-secret", downloadTargets[1]); err != nil {
		t.Fatalf("download: %v", err)
	}
	stored, err := os.ReadFile(GeoLiteFilePath(GeoLiteCountryFileName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, database) {
		t.Fatal("the redirected download did not replace the database")
	}
}
