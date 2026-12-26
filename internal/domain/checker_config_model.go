package domain

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/base64"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// CheckerConfig maps each distinct (workspace_id, config_key) pair to a compact
// 32-bit identifier shared by proxy_statistics, proxy_latest_statistics,
// proxy_checker_plans, and workspace defaults. ID 0 is reserved for unset/legacy
// evidence with no configuration key.
type CheckerConfig struct {
	ID          int32  `gorm:"primaryKey;autoIncrement"`
	WorkspaceID uint   `gorm:"not null;uniqueIndex:idx_checker_configs_workspace_key,priority:1"`
	ConfigKey   string `gorm:"size:64;not null;uniqueIndex:idx_checker_configs_workspace_key,priority:2"`
}

func (CheckerConfig) TableName() string {
	return "checker_configs"
}

// ProxyResponseBody stores content-addressed, optionally deflate-compressed
// checker judge response bodies referenced by proxy_statistics.response_body_id.
type ProxyResponseBody struct {
	ID         int32     `gorm:"primaryKey;autoIncrement"`
	LastSeenAt time.Time `gorm:"not null;index"`
	BodyHash   []byte    `gorm:"type:bytea;not null;uniqueIndex"`
	Body       []byte    `gorm:"type:bytea;not null"`
}

func (ProxyResponseBody) TableName() string {
	return "proxy_response_bodies"
}

// Int32Array stores a slice of signed 32-bit integers as PostgreSQL integer[]
// and as a JSON integer array in SQLite. Empty slices serialize as SQL NULL.
type Int32Array []int32

func (Int32Array) GormDataType() string {
	return "text"
}

func (Int32Array) GormDBDataType(db *gorm.DB, _ *schema.Field) string {
	if db != nil && db.Dialector != nil && db.Dialector.Name() == "postgres" {
		return "integer[]"
	}
	return "text"
}

func (a Int32Array) GormValue(_ context.Context, db *gorm.DB) clause.Expr {
	if len(a) == 0 {
		return clause.Expr{SQL: "NULL"}
	}
	if db != nil && db.Dialector != nil && db.Dialector.Name() == "sqlite" {
		return clause.Expr{SQL: "?", Vars: []any{formatInt32Slice(a, '[', ']')}}
	}
	return clause.Expr{SQL: "?", Vars: []any{formatInt32Slice(a, '{', '}')}}
}

func (a Int32Array) Value() (driver.Value, error) {
	if len(a) == 0 {
		return nil, nil
	}
	return formatInt32Slice(a, '{', '}'), nil
}

func (a *Int32Array) Scan(src any) error {
	if src == nil {
		*a = nil
		return nil
	}
	var raw string
	switch v := src.(type) {
	case string:
		raw = v
	case []byte:
		raw = string(v)
	default:
		return fmt.Errorf("domain.Int32Array: unsupported scan type %T", src)
	}
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "{}" || raw == "[]" || strings.EqualFold(raw, "null") {
		*a = nil
		return nil
	}
	if (raw[0] == '{' && raw[len(raw)-1] == '}') || (raw[0] == '[' && raw[len(raw)-1] == ']') {
		raw = strings.TrimSpace(raw[1 : len(raw)-1])
	}
	if raw == "" {
		*a = nil
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make(Int32Array, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" || strings.EqualFold(trimmed, "null") {
			continue
		}
		parsed, err := strconv.ParseInt(trimmed, 10, 32)
		if err != nil {
			return fmt.Errorf("domain.Int32Array: parse %q: %w", trimmed, err)
		}
		out = append(out, int32(parsed))
	}
	*a = out
	return nil
}

func formatInt32Slice(values []int32, open, close byte) string {
	var b strings.Builder
	b.Grow(len(values)*6 + 2)
	b.WriteByte(open)
	for i, v := range values {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(int64(v), 10))
	}
	b.WriteByte(close)
	return b.String()
}

const (
	encodedBodyRawMagic     byte = 0x00
	encodedBodyDeflateMagic byte = 0x01
	compressedTextPrefix         = "z1:"
)

// HashResponseBody returns the SHA-256 digest used to deduplicate checker
// response bodies losslessly.
func HashResponseBody(body string) []byte {
	sum := sha256.Sum256([]byte(body))
	return sum[:]
}

// ResponseBodyEncoder reuses a single deflate compressor and scratch buffer
// across a batch of response bodies to avoid per-body compressor allocation.
// It is not safe for concurrent use by multiple goroutines.
type ResponseBodyEncoder struct {
	writer *flate.Writer
	buf    bytes.Buffer
}

// Encode compresses a non-empty response body with raw deflate when doing so
// saves bytes, storing a 1-byte format prefix for lossless decoding.
func (e *ResponseBodyEncoder) Encode(body string) []byte {
	raw := []byte(body)
	if len(raw) == 0 {
		return nil
	}
	if len(raw) > 32 {
		if compressed, ok := e.deflate(raw); ok && len(compressed) < len(raw) {
			out := make([]byte, 1+len(compressed))
			out[0] = encodedBodyDeflateMagic
			copy(out[1:], compressed)
			if e.buf.Cap() > 64*1024 {
				e.buf = bytes.Buffer{}
			}
			return out
		}
		if e.buf.Cap() > 64*1024 {
			e.buf = bytes.Buffer{}
		}
	}
	out := make([]byte, 1+len(raw))
	out[0] = encodedBodyRawMagic
	copy(out[1:], raw)
	return out
}

func (e *ResponseBodyEncoder) deflate(raw []byte) ([]byte, bool) {
	e.buf.Reset()
	if e.writer == nil {
		w, err := flate.NewWriter(&e.buf, flate.DefaultCompression)
		if err != nil {
			return nil, false
		}
		e.writer = w
	} else {
		e.writer.Reset(&e.buf)
	}
	if _, err := e.writer.Write(raw); err != nil {
		_ = e.writer.Close()
		e.writer = nil
		return nil, false
	}
	if err := e.writer.Close(); err != nil {
		e.writer = nil
		return nil, false
	}
	return e.buf.Bytes(), true
}

// EncodeResponseBody compresses a non-empty response body with raw deflate when
// doing so saves bytes, storing a 1-byte format prefix for lossless decoding.
func EncodeResponseBody(body string) []byte {
	var enc ResponseBodyEncoder
	return enc.Encode(body)
}

// DecodeResponseBody restores the exact original response body string.
func DecodeResponseBody(encoded []byte) string {
	if len(encoded) == 0 {
		return ""
	}
	switch encoded[0] {
	case encodedBodyRawMagic:
		return string(encoded[1:])
	case encodedBodyDeflateMagic:
		if inflated, err := inflateBytes(encoded[1:]); err == nil {
			return string(inflated)
		}
		return ""
	default:
		return string(encoded)
	}
}

// CompressBytes compresses JSON or other byte payloads using raw deflate with a
// 0x01 magic byte when compression reduces size. JSON payloads starting with
// '{' or '[' are returned unchanged when compression does not shrink them.
func CompressBytes(raw []byte) []byte {
	if len(raw) <= 64 {
		return raw
	}
	compressed, ok := deflateBytes(raw)
	if !ok || 1+len(compressed) >= len(raw) {
		return raw
	}
	out := make([]byte, 1+len(compressed))
	out[0] = encodedBodyDeflateMagic
	copy(out[1:], compressed)
	return out
}

// DecompressBytes restores payloads produced by CompressBytes while transparently
// accepting legacy uncompressed JSON bytes.
func DecompressBytes(stored []byte) ([]byte, error) {
	if len(stored) == 0 {
		return nil, nil
	}
	if stored[0] == encodedBodyDeflateMagic {
		return inflateBytes(stored[1:])
	}
	return stored, nil
}

// CompressJSONText compresses a JSON text column into a compact prefixed string
// when doing so saves bytes.
func CompressJSONText(raw string) string {
	if len(raw) <= 64 {
		return raw
	}
	compressed, ok := deflateBytes([]byte(raw))
	if !ok {
		return raw
	}
	encoded := compressedTextPrefix + base64.RawStdEncoding.EncodeToString(compressed)
	if len(encoded) >= len(raw) {
		return raw
	}
	return encoded
}

// DecompressJSONText restores text produced by CompressJSONText while accepting
// legacy raw JSON strings unchanged.
func DecompressJSONText(stored string) string {
	if !strings.HasPrefix(stored, compressedTextPrefix) {
		return stored
	}
	data, err := base64.RawStdEncoding.DecodeString(strings.TrimPrefix(stored, compressedTextPrefix))
	if err != nil {
		return stored
	}
	inflated, err := inflateBytes(data)
	if err != nil {
		return stored
	}
	return string(inflated)
}

func deflateBytes(raw []byte) ([]byte, bool) {
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, flate.DefaultCompression)
	if err != nil {
		return nil, false
	}
	if _, err := w.Write(raw); err != nil {
		_ = w.Close()
		return nil, false
	}
	if err := w.Close(); err != nil {
		return nil, false
	}
	return buf.Bytes(), true
}

func inflateBytes(compressed []byte) ([]byte, error) {
	r := flate.NewReader(bytes.NewReader(compressed))
	defer r.Close()
	return io.ReadAll(r)
}
