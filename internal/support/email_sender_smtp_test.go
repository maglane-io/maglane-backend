package support

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const envTestSMTPCertificate = "MAGLANE_TEST_SMTP_CERTIFICATE"

// The sender verifies the server certificate against the system roots, which a
// process loads once. The scenarios therefore run in a child process whose
// roots are the test certificate.
func TestSendEmailReportsTheOutcomeOfData(t *testing.T) {
	if path := os.Getenv(envTestSMTPCertificate); path != "" {
		runSendEmailScenarios(t, path)
		return
	}
	if runtime.GOOS == "windows" || runtime.GOOS == "darwin" {
		t.Skip("SSL_CERT_FILE does not replace the system roots on this platform")
	}
	path := writeTestSMTPCertificate(t)
	child := exec.Command(os.Args[0], "-test.run=^TestSendEmailReportsTheOutcomeOfData$", "-test.count=1", "-test.v")
	child.Env = append(os.Environ(), "SSL_CERT_FILE="+path, "SSL_CERT_DIR="+t.TempDir(), envTestSMTPCertificate+"="+path)
	output, err := child.CombinedOutput()
	if err != nil {
		t.Fatalf("SMTP scenarios failed: %v\n%s", err, output)
	}
}

func runSendEmailScenarios(t *testing.T, certificatePath string) {
	certificate, err := tls.LoadX509KeyPair(certificatePath, certificatePath)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		// An empty reply closes the connection instead of answering.
		recipientReply, dataReply, acceptReply, quitReply string
		wantError                                         string
	}{
		{"accepted and closed cleanly", "250 ok", "354 go", "250 queued", "221 bye", ""},
		{"accepted and disconnected on QUIT", "250 ok", "354 go", "250 queued", "", ""},
		{"accepted and QUIT refused", "250 ok", "354 go", "250 queued", "421 shutting down", ""},
		{"recipient refused", "550 no such user", "354 go", "250 queued", "221 bye", "smtp RCPT TO failed"},
		{"DATA refused", "250 ok", "451 try later", "250 queued", "221 bye", "smtp DATA failed"},
		{"message refused", "250 ok", "354 go", "554 rejected", "221 bye", "smtp finalize failed"},
		{"disconnected before acceptance", "250 ok", "354 go", "", "221 bye", "smtp finalize failed"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			messages := make(chan string, 1)
			go serveTestSMTP(listener, certificate, tt.recipientReply, tt.dataReply, tt.acceptReply, tt.quitReply, messages)

			err = SendEmail(EmailConfig{
				FromAddress: "sender@example.test",
				SMTPHost:    "127.0.0.1",
				SMTPPort:    listener.Addr().(*net.TCPAddr).Port,
			}, "user@example.test", "Hello", "Plain body")

			if tt.wantError == "" {
				if err != nil {
					t.Fatalf("an accepted message was reported as failed: %v", err)
				}
				if message := <-messages; !strings.Contains(message, "Plain body") {
					t.Fatalf("server accepted %q", message)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("error = %v, want %q", err, tt.wantError)
			}
		})
	}
}

func serveTestSMTP(listener net.Listener, certificate tls.Certificate, recipientReply, dataReply, acceptReply, quitReply string, messages chan<- string) {
	conn, err := listener.Accept()
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
	reader := bufio.NewReader(conn)
	// reply returns false when the scenario drops the connection.
	reply := func(line string) bool {
		if line == "" {
			return false
		}
		_, err := conn.Write([]byte(line + "\r\n"))
		return err == nil
	}
	if !reply("220 test ESMTP") {
		return
	}
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		command := strings.ToUpper(strings.TrimSpace(line))
		answered := false
		switch {
		case strings.HasPrefix(command, "EHLO"):
			answered = reply("250-test\r\n250 STARTTLS")
		case command == "STARTTLS":
			if !reply("220 ready") {
				return
			}
			conn = tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{certificate}})
			reader = bufio.NewReader(conn)
			answered = true
		case strings.HasPrefix(command, "MAIL FROM"):
			answered = reply("250 ok")
		case strings.HasPrefix(command, "RCPT TO"):
			answered = reply(recipientReply)
		case command == "DATA":
			if !reply(dataReply) {
				return
			}
			if !strings.HasPrefix(dataReply, "354") {
				answered = true
				break
			}
			var message strings.Builder
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					return
				}
				if line == ".\r\n" {
					break
				}
				message.WriteString(line)
			}
			messages <- message.String()
			answered = reply(acceptReply)
		case command == "QUIT":
			reply(quitReply)
			return
		default:
			answered = reply("502 unknown command")
		}
		if !answered {
			return
		}
	}
}

// writeTestSMTPCertificate writes a self-signed certificate for 127.0.0.1 and
// its key to one PEM file.
func writeTestSMTPCertificate(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "maglane smtp test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	encodedKey, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	data := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encodedKey})...)
	path := filepath.Join(t.TempDir(), "smtp.pem")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
