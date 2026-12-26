package domain

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestReputationSignalsCodec_LosslessRoundTripAndShrinks(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 123456000, time.UTC)
	whitelisted := true
	cases := []struct {
		name    string
		signals map[string]any
	}{
		{
			name: "protocol",
			signals: map[string]any{
				"uptime_score":      0.8,
				"uptime_ratio":      0.8,
				"recency_score":     0.95,
				"latency_score":     0.9123456789012345,
				"anonymity_score":   1.0,
				"anonymity":         "elite",
				"estimated_type":    "datacenter",
				"failures_score":    1.0,
				"failure_streak":    uint16(0),
				"sample_checks":     15,
				"sample_successes":  12,
				"sample_window_h":   720.0,
				"recency_minutes":   12.5,
				"latency_median_ms": uint16(180),
			},
		},
		{
			name: "overall_with_abuseipdb_and_custom_keys",
			signals: map[string]any{
				"components": map[string]any{
					"http":  map[string]any{"score": 75.5, "label": "good", "checks": 15, "success": 12},
					"https": map[string]any{"score": 82.25, "label": "good", "checks": 15, "success": 13},
				},
				"combined": map[string]any{
					"uptime_score":      0.8333333333333334,
					"uptime_ratio":      0.8333333333333334,
					"recency_score":     0.0,
					"latency_score":     1.0,
					"anonymity_score":   0.8,
					"anonymity":         "anonymous",
					"estimated_type":    "residential",
					"failures_score":    0.5,
					"failure_streak":    uint16(2),
					"sample_checks":     30,
					"sample_successes":  25,
					"sample_window_h":   168.5,
					"recency_minutes":   42.75,
					"latency_median_ms": uint16(210),
				},
				"abuseipdb": map[string]any{
					"abuse_confidence_score": 12,
					"reputation_score":       88.0,
					"checked_at":             now,
					"total_reports":          3,
					"num_distinct_users":     2,
					"usage_type":             "Data Center/Web Hosting/Transit",
					"isp":                    "Example ISP",
					"domain":                 "example.test",
					"country_code":           "DE",
					"is_whitelisted":         &whitelisted,
					"is_tor":                 false,
					"weight":                 0.8,
					"last_reported_at":       now.Add(-time.Hour),
				},
				"custom_unknown_key": []any{"a", 1, true, nil},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawJSON, err := json.Marshal(tc.signals)
			if err != nil {
				t.Fatalf("marshal json: %v", err)
			}
			var want map[string]any
			if err := json.Unmarshal(rawJSON, &want); err != nil {
				t.Fatalf("unmarshal json: %v", err)
			}

			encoded, err := EncodeReputationSignals(tc.signals)
			if err != nil {
				t.Fatalf("encode signals: %v", err)
			}
			if len(encoded) >= len(rawJSON)/2 {
				t.Fatalf("expected >50%% shrinkage: raw=%d encoded=%d", len(rawJSON), len(encoded))
			}

			got, err := DecodeReputationSignals(encoded)
			if err != nil {
				t.Fatalf("decode signals: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("round-trip mismatch:\ngot =%#v\nwant=%#v", got, want)
			}

			// Legacy JSON payloads remain directly decodable.
			gotLegacy, err := DecodeReputationSignals(rawJSON)
			if err != nil {
				t.Fatalf("decode legacy json: %v", err)
			}
			if !reflect.DeepEqual(gotLegacy, want) {
				t.Fatalf("legacy decode mismatch:\ngot =%#v\nwant=%#v", gotLegacy, want)
			}

			// Re-encoding from raw JSON matches binary encoding.
			reencoded, err := EncodeReputationSignalsJSON(rawJSON)
			if err != nil {
				t.Fatalf("encode from json: %v", err)
			}
			gotReencoded, err := DecodeReputationSignals(reencoded)
			if err != nil {
				t.Fatalf("decode reencoded: %v", err)
			}
			if !reflect.DeepEqual(gotReencoded, want) {
				t.Fatalf("reencoded mismatch:\ngot =%#v\nwant=%#v", gotReencoded, want)
			}
		})
	}
}

func TestResponseBodyAndJSONCompression_RoundTrip(t *testing.T) {
	short := "OK"
	if got := DecodeResponseBody(EncodeResponseBody(short)); got != short {
		t.Fatalf("short body round-trip = %q, want %q", got, short)
	}
	judge := "HTTP_HOST = judge-1.example.test\nHTTP_USER_AGENT = Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36\nHTTP_ACCEPT = text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8\nHTTP_ACCEPT_LANGUAGE = en-US,en;q=0.5\nREMOTE_ADDR = 198.51.100.42\nREQUEST_METHOD = GET\nSERVER_PROTOCOL = HTTP/1.1\n"
	enc := EncodeResponseBody(judge)
	if len(enc) >= len(judge) {
		t.Fatalf("expected compressed judge body: raw=%d enc=%d", len(judge), len(enc))
	}
	if got := DecodeResponseBody(enc); got != judge {
		t.Fatalf("judge body round-trip mismatch")
	}

	jsonText := `{"ip":"198.51.100.1","location":{"continent_code":"EU","continent_name":"Europe","country_code2":"DE","country_code3":"DEU","country_name":"Germany","country_name_official":"Federal Republic of Germany","state_prov":"Hesse","district":"Frankfurt am Main","city":"Frankfurt","zipcode":"60311","latitude":"50.11092","longitude":"8.68213","is_eu":true,"country_flag":"https://ipgeolocation.io/static/flags/de_64.png"},"asn":{"as_number":"AS64500","organization":"Example Network Infrastructure GmbH","country":"DE","type":"hosting","domain":"example-network.test","date_allocated":"2015-04-01","rir":"RIPE"},"company":{"name":"Example Network Infrastructure GmbH","type":"hosting","domain":"example-network.test"},"security":{"threat_score":40,"is_tor":false,"is_proxy":true,"proxy_type":"DCH","proxy_provider_names":["Example Cloud"],"proxy_confidence_score":85,"is_anonymous":true,"is_known_attacker":false,"is_bot":false,"is_spam":false,"is_cloud_provider":true,"cloud_provider_name":"Example Cloud"}}`
	compText := CompressJSONText(jsonText)
	if len(compText) >= len(jsonText) {
		t.Fatalf("expected compressed json text: raw=%d comp=%d", len(jsonText), len(compText))
	}
	if got := DecompressJSONText(compText); got != jsonText {
		t.Fatalf("json text round-trip mismatch")
	}
	if got := DecompressJSONText(jsonText); got != jsonText {
		t.Fatalf("legacy json text passthrough mismatch")
	}

	compBytes := CompressBytes([]byte(jsonText))
	if len(compBytes) >= len(jsonText) {
		t.Fatalf("expected compressed bytes: raw=%d comp=%d", len(jsonText), len(compBytes))
	}
	gotBytes, err := DecompressBytes(compBytes)
	if err != nil || string(gotBytes) != jsonText {
		t.Fatalf("bytes round-trip = %q, %v", string(gotBytes), err)
	}
}

func TestResponseBodyEncoderReusesCompressorLosslessly(t *testing.T) {
	var enc ResponseBodyEncoder
	inputs := []string{
		"OK",
		"HTTP/1.1 200 OK\r\nREMOTE_ADDR=198.51.100.1\r\nHTTP_HOST=judge1.example.test\r\nHTTP_ACCEPT=*/*\r\n",
		"HTTP/1.1 200 OK\r\nREMOTE_ADDR=198.51.100.2\r\nHTTP_HOST=judge2.example.test\r\nHTTP_ACCEPT=*/*\r\n",
		strings.Repeat("REMOTE_ADDR=203.0.113.9\nHTTP_X_FORWARDED_FOR=none\n", 2000), // >64KB buffer reset check
		"HTTP/1.1 200 OK\r\nREMOTE_ADDR=198.51.100.3\r\nHTTP_HOST=judge3.example.test\r\nHTTP_ACCEPT=*/*\r\n",
	}
	encoded := make([][]byte, len(inputs))
	for i, in := range inputs {
		encoded[i] = enc.Encode(in)
	}
	// Decode after all encodes complete to verify there is no slice aliasing.
	for i, in := range inputs {
		if got := DecodeResponseBody(encoded[i]); got != in {
			t.Fatalf("input %d round-trip mismatch: got len %d, want len %d", i, len(got), len(in))
		}
	}
}

func TestInt32ArrayScanAndFormat(t *testing.T) {
	var arr Int32Array
	for _, input := range []any{"{1,-2,42}", []byte("[1, -2, 42]")} {
		if err := arr.Scan(input); err != nil {
			t.Fatalf("scan %v: %v", input, err)
		}
		if !reflect.DeepEqual(arr, Int32Array{1, -2, 42}) {
			t.Fatalf("scanned = %v", arr)
		}
	}
	if err := arr.Scan(nil); err != nil || arr != nil {
		t.Fatalf("scan nil = %v, %v", arr, err)
	}
	if err := arr.Scan("{}"); err != nil || arr != nil {
		t.Fatalf("scan empty = %v, %v", arr, err)
	}
	// Edge float values in signals codec
	edge, err := EncodeReputationSignals(map[string]any{"neg_zero": math.Copysign(0, -1), "tiny": 1e-300})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := DecodeReputationSignals(edge)
	if err != nil || dec["tiny"] != 1e-300 {
		t.Fatalf("edge float decode = %#v, %v", dec, err)
	}
}
