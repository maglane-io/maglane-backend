package abuseipdb

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func clientReturning(body string) Client {
	return Client{HTTPClient: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"X-Ratelimit-Limit": {"1000"}, "X-Ratelimit-Remaining": {"998"}},
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    req,
		}, nil
	})}}
}

func TestCheckRejectsResponsesWithoutAScoreForTheRequestedIP(t *testing.T) {
	for name, body := range map[string]string{
		"empty object":      `{}`,
		"null":              `null`,
		"null data":         `{"data":null}`,
		"empty data":        `{"data":{}}`,
		"score missing":     `{"data":{"ipAddress":"192.0.2.80","totalReports":4}}`,
		"score null":        `{"data":{"ipAddress":"192.0.2.80","abuseConfidenceScore":null}}`,
		"address missing":   `{"data":{"abuseConfidenceScore":0}}`,
		"address invalid":   `{"data":{"ipAddress":"not-an-ip","abuseConfidenceScore":0}}`,
		"different address": `{"data":{"ipAddress":"192.0.2.81","abuseConfidenceScore":0}}`,
	} {
		t.Run(name, func(t *testing.T) {
			result, rate, err := clientReturning(body).Check(context.Background(), "key", "192.0.2.80", 30)
			if err == nil {
				t.Fatalf("Check accepted %s as %+v", body, result)
			}
			if rate.Limit != 1000 || rate.Remaining != 998 {
				t.Fatalf("rate limit = %+v, want the response's quota kept", rate)
			}
		})
	}
}

func TestCheckAcceptsScoresForTheRequestedIP(t *testing.T) {
	for _, tt := range []struct {
		name, requested, returned string
		score                     string
		want                      int
	}{
		{"legitimate zero", "192.0.2.80", "192.0.2.80", "0", 0},
		{"reported address", "192.0.2.80", "192.0.2.80", "87", 87},
		{"IPv6 spelling differs", "2001:db8::1", "2001:0DB8:0000:0000:0000:0000:0000:0001", "12", 12},
		{"IPv4-mapped IPv6", "::ffff:192.0.2.80", "192.0.2.80", "12", 12},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body := `{"data":{"ipAddress":"` + tt.returned + `","abuseConfidenceScore":` + tt.score + `}}`
			result, _, err := clientReturning(body).Check(context.Background(), "key", tt.requested, 30)
			if err != nil {
				t.Fatalf("Check: %v", err)
			}
			if result.AbuseConfidenceScore != tt.want {
				t.Fatalf("score = %d, want %d", result.AbuseConfidenceScore, tt.want)
			}
		})
	}
}
