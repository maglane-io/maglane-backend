package domain

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

const reputationSignalsBinaryMagic byte = 0x01

const (
	sigTagNil byte = iota
	sigTagFalse
	sigTagTrue
	sigTagZero
	sigTagOne
	sigTagVarInt
	sigTagFloat32
	sigTagFloat64
	sigTagEnumStr
	sigTagString
	sigTagMap
	sigTagSlice
	sigTagDec2
	sigTagDec4
)

// EncodeReputationSignals serializes a reputation signals map into a compact,
// lossless binary format with dictionary-coded keys and compact numeric/enum
// encodings. DecodeReputationSignals restores the exact JSON-equivalent
// map[string]any representation.
func EncodeReputationSignals(signals map[string]any) ([]byte, error) {
	if len(signals) == 0 {
		return nil, nil
	}
	buf := make([]byte, 0, 96)
	buf = append(buf, reputationSignalsBinaryMagic)
	var err error
	buf, err = encodeSignalMap(buf, signals)
	if err != nil {
		return nil, err
	}
	return buf, nil
}

// EncodeReputationSignalsJSON converts an existing JSON signals payload into
// the compact binary format. Non-object or empty inputs return nil or raw bytes.
func EncodeReputationSignalsJSON(rawJSON []byte) ([]byte, error) {
	trimmed := bytes.TrimSpace(rawJSON)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == reputationSignalsBinaryMagic {
		return trimmed, nil
	}
	var decoded map[string]any
	if err := json.Unmarshal(trimmed, &decoded); err != nil {
		return nil, err
	}
	return EncodeReputationSignals(decoded)
}

// DecodeReputationSignals decodes either the compact binary representation or a
// legacy JSON payload into map[string]any.
func DecodeReputationSignals(payload []byte) (map[string]any, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	if payload[0] == reputationSignalsBinaryMagic {
		decoded, rest, err := decodeSignalMap(payload[1:])
		if err != nil {
			return nil, err
		}
		if len(rest) != 0 {
			return nil, errors.New("reputation signals: trailing bytes")
		}
		return decoded, nil
	}
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return nil, err
	}
	return decoded, nil
}

func encodeSignalMap(buf []byte, m map[string]any) ([]byte, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	buf = binary.AppendUvarint(buf, uint64(len(keys)))
	for _, k := range keys {
		if id := reputationKeyToID(k); id != 0 {
			buf = append(buf, id)
		} else {
			buf = append(buf, 0)
			buf = binary.AppendUvarint(buf, uint64(len(k)))
			buf = append(buf, k...)
		}
		var err error
		buf, err = encodeSignalValue(buf, m[k])
		if err != nil {
			return nil, err
		}
	}
	return buf, nil
}

func encodeSignalValue(buf []byte, v any) ([]byte, error) {
	switch val := v.(type) {
	case nil:
		return append(buf, sigTagNil), nil
	case bool:
		if val {
			return append(buf, sigTagTrue), nil
		}
		return append(buf, sigTagFalse), nil
	case *bool:
		if val == nil {
			return append(buf, sigTagNil), nil
		}
		if *val {
			return append(buf, sigTagTrue), nil
		}
		return append(buf, sigTagFalse), nil
	case int:
		return encodeSignalFloat(buf, float64(val)), nil
	case int8:
		return encodeSignalFloat(buf, float64(val)), nil
	case int16:
		return encodeSignalFloat(buf, float64(val)), nil
	case int32:
		return encodeSignalFloat(buf, float64(val)), nil
	case int64:
		return encodeSignalFloat(buf, float64(val)), nil
	case uint:
		return encodeSignalFloat(buf, float64(val)), nil
	case uint8:
		return encodeSignalFloat(buf, float64(val)), nil
	case uint16:
		return encodeSignalFloat(buf, float64(val)), nil
	case uint32:
		return encodeSignalFloat(buf, float64(val)), nil
	case uint64:
		return encodeSignalFloat(buf, float64(val)), nil
	case float32:
		return encodeSignalFloat(buf, float64(val)), nil
	case float64:
		return encodeSignalFloat(buf, val), nil
	case json.Number:
		f, err := val.Float64()
		if err != nil {
			return nil, err
		}
		return encodeSignalFloat(buf, f), nil
	case time.Time:
		return encodeSignalString(buf, val.Format(time.RFC3339Nano)), nil
	case *time.Time:
		if val == nil {
			return append(buf, sigTagNil), nil
		}
		return encodeSignalString(buf, val.Format(time.RFC3339Nano)), nil
	case string:
		return encodeSignalString(buf, val), nil
	case map[string]any:
		if val == nil {
			return append(buf, sigTagNil), nil
		}
		buf = append(buf, sigTagMap)
		return encodeSignalMap(buf, val)
	case []any:
		if val == nil {
			return append(buf, sigTagNil), nil
		}
		buf = append(buf, sigTagSlice)
		buf = binary.AppendUvarint(buf, uint64(len(val)))
		for _, item := range val {
			var err error
			buf, err = encodeSignalValue(buf, item)
			if err != nil {
				return nil, err
			}
		}
		return buf, nil
	default:
		// Fallback via JSON round-trip preserves any custom Go types cleanly.
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		var normalized any
		if err := json.Unmarshal(raw, &normalized); err != nil {
			return nil, err
		}
		return encodeSignalValue(buf, normalized)
	}
}

func encodeSignalFloat(buf []byte, v float64) []byte {
	if v == 0 && !math.Signbit(v) {
		return append(buf, sigTagZero)
	}
	if v == 1 {
		return append(buf, sigTagOne)
	}
	if !math.IsNaN(v) && !math.IsInf(v, 0) && math.Trunc(v) == v && v >= -1e15 && v <= 1e15 {
		buf = append(buf, sigTagVarInt)
		return binary.AppendVarint(buf, int64(v))
	}
	if !math.IsNaN(v) && !math.IsInf(v, 0) && v >= -1e11 && v <= 1e11 {
		if scaled := int64(math.Round(v * 100)); float64(scaled)/100 == v {
			buf = append(buf, sigTagDec2)
			return binary.AppendVarint(buf, scaled)
		}
		if scaled := int64(math.Round(v * 10000)); float64(scaled)/10000 == v {
			buf = append(buf, sigTagDec4)
			return binary.AppendVarint(buf, scaled)
		}
	}
	if f32 := float32(v); float64(f32) == v && !math.IsNaN(v) {
		buf = append(buf, sigTagFloat32)
		return binary.LittleEndian.AppendUint32(buf, math.Float32bits(f32))
	}
	buf = append(buf, sigTagFloat64)
	return binary.LittleEndian.AppendUint64(buf, math.Float64bits(v))
}

func encodeSignalString(buf []byte, s string) []byte {
	if id := reputationEnumToID(s); id != 0 {
		return append(buf, sigTagEnumStr, id)
	}
	buf = append(buf, sigTagString)
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

func decodeSignalMap(data []byte) (map[string]any, []byte, error) {
	count, n := binary.Uvarint(data)
	if n <= 0 || count > 10000 {
		return nil, nil, errors.New("reputation signals: invalid map length")
	}
	data = data[n:]
	out := make(map[string]any, count)
	for i := uint64(0); i < count; i++ {
		if len(data) == 0 {
			return nil, nil, errors.New("reputation signals: truncated key")
		}
		keyID := data[0]
		data = data[1:]
		var key string
		if keyID != 0 {
			key = reputationIDToKey(keyID)
			if key == "" {
				return nil, nil, fmt.Errorf("reputation signals: unknown key id %d", keyID)
			}
		} else {
			kLen, kn := binary.Uvarint(data)
			if kn <= 0 || uint64(len(data)-kn) < kLen {
				return nil, nil, errors.New("reputation signals: truncated literal key")
			}
			data = data[kn:]
			key = string(data[:kLen])
			data = data[kLen:]
		}
		var val any
		var err error
		val, data, err = decodeSignalValue(data)
		if err != nil {
			return nil, nil, err
		}
		out[key] = val
	}
	return out, data, nil
}

func decodeSignalValue(data []byte) (any, []byte, error) {
	if len(data) == 0 {
		return nil, nil, errors.New("reputation signals: truncated value")
	}
	tag := data[0]
	data = data[1:]
	switch tag {
	case sigTagNil:
		return nil, data, nil
	case sigTagFalse:
		return false, data, nil
	case sigTagTrue:
		return true, data, nil
	case sigTagZero:
		return float64(0), data, nil
	case sigTagOne:
		return float64(1), data, nil
	case sigTagVarInt:
		v, n := binary.Varint(data)
		if n <= 0 {
			return nil, nil, errors.New("reputation signals: invalid varint")
		}
		return float64(v), data[n:], nil
	case sigTagDec2:
		v, n := binary.Varint(data)
		if n <= 0 {
			return nil, nil, errors.New("reputation signals: invalid dec2")
		}
		return float64(v) / 100, data[n:], nil
	case sigTagDec4:
		v, n := binary.Varint(data)
		if n <= 0 {
			return nil, nil, errors.New("reputation signals: invalid dec4")
		}
		return float64(v) / 10000, data[n:], nil
	case sigTagFloat32:
		if len(data) < 4 {
			return nil, nil, errors.New("reputation signals: truncated float32")
		}
		v := math.Float32frombits(binary.LittleEndian.Uint32(data[:4]))
		return float64(v), data[4:], nil
	case sigTagFloat64:
		if len(data) < 8 {
			return nil, nil, errors.New("reputation signals: truncated float64")
		}
		v := math.Float64frombits(binary.LittleEndian.Uint64(data[:8]))
		return v, data[8:], nil
	case sigTagEnumStr:
		if len(data) == 0 {
			return nil, nil, errors.New("reputation signals: truncated enum string")
		}
		s, ok := reputationIDToEnum(data[0])
		if !ok {
			return nil, nil, fmt.Errorf("reputation signals: unknown enum id %d", data[0])
		}
		return s, data[1:], nil
	case sigTagString:
		sLen, sn := binary.Uvarint(data)
		if sn <= 0 || uint64(len(data)-sn) < sLen {
			return nil, nil, errors.New("reputation signals: truncated string")
		}
		data = data[sn:]
		return string(data[:sLen]), data[sLen:], nil
	case sigTagMap:
		return decodeSignalMap(data)
	case sigTagSlice:
		count, n := binary.Uvarint(data)
		if n <= 0 || count > 10000 {
			return nil, nil, errors.New("reputation signals: invalid slice length")
		}
		data = data[n:]
		items := make([]any, count)
		for i := uint64(0); i < count; i++ {
			var err error
			items[i], data, err = decodeSignalValue(data)
			if err != nil {
				return nil, nil, err
			}
		}
		return items, data, nil
	default:
		return nil, nil, fmt.Errorf("reputation signals: unknown tag %d", tag)
	}
}

func reputationKeyToID(key string) byte {
	switch key {
	case "uptime_score":
		return 1
	case "uptime_ratio":
		return 2
	case "recency_score":
		return 3
	case "latency_score":
		return 4
	case "anonymity_score":
		return 5
	case "anonymity":
		return 6
	case "estimated_type":
		return 7
	case "failures_score":
		return 8
	case "failure_streak":
		return 9
	case "sample_checks":
		return 10
	case "sample_successes":
		return 11
	case "sample_window_h":
		return 12
	case "recency_minutes":
		return 13
	case "latency_median_ms":
		return 14
	case "components":
		return 15
	case "combined":
		return 16
	case "abuseipdb":
		return 17
	case "score":
		return 18
	case "label":
		return 19
	case "checks":
		return 20
	case "success":
		return 21
	case "http":
		return 22
	case "https":
		return 23
	case "socks4":
		return 24
	case "socks5":
		return 25
	case "unknown":
		return 26
	case "abuse_confidence_score":
		return 27
	case "reputation_score":
		return 28
	case "checked_at":
		return 29
	case "total_reports":
		return 30
	case "num_distinct_users":
		return 31
	case "usage_type":
		return 32
	case "isp":
		return 33
	case "domain":
		return 34
	case "country_code":
		return 35
	case "is_whitelisted":
		return 36
	case "is_tor":
		return 37
	case "weight":
		return 38
	case "last_reported_at":
		return 39
	default:
		return 0
	}
}

func reputationIDToKey(id byte) string {
	switch id {
	case 1:
		return "uptime_score"
	case 2:
		return "uptime_ratio"
	case 3:
		return "recency_score"
	case 4:
		return "latency_score"
	case 5:
		return "anonymity_score"
	case 6:
		return "anonymity"
	case 7:
		return "estimated_type"
	case 8:
		return "failures_score"
	case 9:
		return "failure_streak"
	case 10:
		return "sample_checks"
	case 11:
		return "sample_successes"
	case 12:
		return "sample_window_h"
	case 13:
		return "recency_minutes"
	case 14:
		return "latency_median_ms"
	case 15:
		return "components"
	case 16:
		return "combined"
	case 17:
		return "abuseipdb"
	case 18:
		return "score"
	case 19:
		return "label"
	case 20:
		return "checks"
	case 21:
		return "success"
	case 22:
		return "http"
	case 23:
		return "https"
	case 24:
		return "socks4"
	case 25:
		return "socks5"
	case 26:
		return "unknown"
	case 27:
		return "abuse_confidence_score"
	case 28:
		return "reputation_score"
	case 29:
		return "checked_at"
	case 30:
		return "total_reports"
	case 31:
		return "num_distinct_users"
	case 32:
		return "usage_type"
	case 33:
		return "isp"
	case 34:
		return "domain"
	case 35:
		return "country_code"
	case 36:
		return "is_whitelisted"
	case 37:
		return "is_tor"
	case 38:
		return "weight"
	case 39:
		return "last_reported_at"
	default:
		return ""
	}
}

func reputationEnumToID(value string) byte {
	switch value {
	case "":
		return 1
	case "elite":
		return 2
	case "anonymous":
		return 3
	case "transparent":
		return 4
	case "datacenter":
		return 5
	case "residential":
		return 6
	case "isp":
		return 7
	case "good":
		return 8
	case "neutral":
		return 9
	case "poor":
		return 10
	case "unknown":
		return 11
	case "http":
		return 12
	case "https":
		return 13
	case "socks4":
		return 14
	case "socks5":
		return 15
	case "Datacenter":
		return 16
	case "Residential":
		return 17
	case "ISP":
		return 18
	default:
		return 0
	}
}

func reputationIDToEnum(id byte) (string, bool) {
	switch id {
	case 1:
		return "", true
	case 2:
		return "elite", true
	case 3:
		return "anonymous", true
	case 4:
		return "transparent", true
	case 5:
		return "datacenter", true
	case 6:
		return "residential", true
	case 7:
		return "isp", true
	case 8:
		return "good", true
	case 9:
		return "neutral", true
	case 10:
		return "poor", true
	case 11:
		return "unknown", true
	case 12:
		return "http", true
	case 13:
		return "https", true
	case 14:
		return "socks4", true
	case 15:
		return "socks5", true
	case 16:
		return "Datacenter", true
	case 17:
		return "Residential", true
	case 18:
		return "ISP", true
	default:
		return "", false
	}
}
