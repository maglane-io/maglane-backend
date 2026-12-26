package pg

import (
	"database/sql/driver"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

// RawBytes wraps a []byte as a driver.Valuer so GORM never expands it as a
// slice when used as the first argument inside SQL function parentheses.
type RawBytes []byte

func (b RawBytes) Value() (driver.Value, error) {
	if b == nil {
		return nil, nil
	}
	return []byte(b), nil
}

// ByteaArray encodes a slice of byte slices as a PostgreSQL bytea[] literal for
// single-parameter ANY(...) / unnest(...) queries.
type ByteaArray [][]byte

func (a ByteaArray) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	total := 2 + len(a)*6
	for _, b := range a {
		total += len(b) * 2
	}
	buf := make([]byte, 0, total)
	buf = append(buf, '{')
	for i, b := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, '"', '\\', '\\', 'x')
		start := len(buf)
		n := hex.EncodedLen(len(b))
		buf = buf[:start+n]
		hex.Encode(buf[start:], b)
		buf = append(buf, '"')
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// TimestamptzArray encodes timestamps as a PostgreSQL timestamptz[] literal.
// Timestamps are truncated to microseconds so text parsing matches pgx's binary
// timestamptz encoder (which truncates rather than rounds sub-microsecond
// nanoseconds).
type TimestamptzArray []time.Time

func (a TimestamptzArray) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	buf := make([]byte, 0, 2+len(a)*34)
	buf = append(buf, '{')
	for i, ts := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, '"')
		buf = ts.UTC().Truncate(time.Microsecond).AppendFormat(buf, time.RFC3339Nano)
		buf = append(buf, '"')
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// NullableTimestamptzArray encodes nullable timestamps as a PostgreSQL
// timestamptz[] literal, truncated to microseconds like TimestamptzArray.
type NullableTimestamptzArray []*time.Time

func (a NullableTimestamptzArray) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	buf := make([]byte, 0, 2+len(a)*34)
	buf = append(buf, '{')
	for i, ts := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		if ts == nil {
			buf = append(buf, "NULL"...)
			continue
		}
		buf = append(buf, '"')
		buf = ts.UTC().Truncate(time.Microsecond).AppendFormat(buf, time.RFC3339Nano)
		buf = append(buf, '"')
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// Uint64Array encodes uint64 values as a PostgreSQL bigint[] literal.
type Uint64Array []uint64

func (a Uint64Array) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	buf := make([]byte, 0, 2+len(a)*10)
	buf = append(buf, '{')
	for i, v := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendUint(buf, v, 10)
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// Int32Array encodes int32 values as a PostgreSQL integer[] literal.
type Int32Array []int32

func (a Int32Array) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	buf := make([]byte, 0, 2+len(a)*8)
	buf = append(buf, '{')
	for i, v := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendInt(buf, int64(v), 10)
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// Int16Array encodes int16 values as a PostgreSQL smallint[] literal.
type Int16Array []int16

func (a Int16Array) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	buf := make([]byte, 0, 2+len(a)*5)
	buf = append(buf, '{')
	for i, v := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = strconv.AppendInt(buf, int64(v), 10)
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// NullableInt32Array encodes nullable int32 values as a PostgreSQL integer[] literal.
type NullableInt32Array []*int32

func (a NullableInt32Array) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	buf := make([]byte, 0, 2+len(a)*8)
	buf = append(buf, '{')
	for i, v := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		if v == nil {
			buf = append(buf, "NULL"...)
			continue
		}
		buf = strconv.AppendInt(buf, int64(*v), 10)
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// NullableInt16Array encodes nullable int16 values as a PostgreSQL smallint[] literal.
type NullableInt16Array []*int16

func (a NullableInt16Array) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	buf := make([]byte, 0, 2+len(a)*6)
	buf = append(buf, '{')
	for i, v := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		if v == nil {
			buf = append(buf, "NULL"...)
			continue
		}
		buf = strconv.AppendInt(buf, int64(*v), 10)
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// BoolArray encodes booleans as a PostgreSQL boolean[] literal.
type BoolArray []bool

func (a BoolArray) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	buf := make([]byte, 0, 2+len(a)*2)
	buf = append(buf, '{')
	for i, v := range a {
		if i > 0 {
			buf = append(buf, ',')
		}
		if v {
			buf = append(buf, 't')
		} else {
			buf = append(buf, 'f')
		}
	}
	buf = append(buf, '}')
	return string(buf), nil
}

// TextArray encodes strings as a PostgreSQL text[] literal.
type TextArray []string

func (a TextArray) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	var b strings.Builder
	b.Grow(2 + len(a)*8)
	b.WriteByte('{')
	for i, s := range a {
		if i > 0 {
			b.WriteByte(',')
		}
		writeQuotedArrayElement(&b, s)
	}
	b.WriteByte('}')
	return b.String(), nil
}

// NullableTextArray encodes nullable strings as a PostgreSQL text[] literal.
type NullableTextArray []*string

func (a NullableTextArray) Value() (driver.Value, error) {
	if len(a) == 0 {
		return "{}", nil
	}
	var b strings.Builder
	b.Grow(2 + len(a)*8)
	b.WriteByte('{')
	for i, s := range a {
		if i > 0 {
			b.WriteByte(',')
		}
		if s == nil {
			b.WriteString("NULL")
			continue
		}
		writeQuotedArrayElement(&b, *s)
	}
	b.WriteByte('}')
	return b.String(), nil
}

func writeQuotedArrayElement(b *strings.Builder, s string) {
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\', '"':
			b.WriteByte('\\')
		}
		b.WriteByte(s[i])
	}
	b.WriteByte('"')
}
