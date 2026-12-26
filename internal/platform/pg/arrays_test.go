package pg

import (
	"testing"
	"time"
)

func TestPostgresArrayLiterals(t *testing.T) {
	v, err := ByteaArray{{0x01, 0xab}, {}}.Value()
	if err != nil || v != `{"\\x01ab","\\x"}` {
		t.Fatalf("ByteaArray = %v, %v", v, err)
	}
	ts := time.Date(2026, 12, 26, 15, 0, 1, 123456000, time.UTC)
	if v, err := (TimestamptzArray{ts}).Value(); err != nil || v != `{"2026-12-26T15:00:01.123456Z"}` {
		t.Fatalf("TimestamptzArray = %v, %v", v, err)
	}
	if v, err := (Uint64Array{1, 42}).Value(); err != nil || v != `{1,42}` {
		t.Fatalf("Uint64Array = %v, %v", v, err)
	}
	if v, err := (Int32Array{-5, 7}).Value(); err != nil || v != `{-5,7}` {
		t.Fatalf("Int32Array = %v, %v", v, err)
	}
	if v, err := (Int16Array{1, 2}).Value(); err != nil || v != `{1,2}` {
		t.Fatalf("Int16Array = %v, %v", v, err)
	}
	i32 := int32(-9)
	if v, err := (NullableInt32Array{&i32, nil}).Value(); err != nil || v != `{-9,NULL}` {
		t.Fatalf("NullableInt32Array = %v, %v", v, err)
	}
	i16 := int16(3)
	if v, err := (NullableInt16Array{nil, &i16}).Value(); err != nil || v != `{NULL,3}` {
		t.Fatalf("NullableInt16Array = %v, %v", v, err)
	}
	if v, err := (BoolArray{true, false}).Value(); err != nil || v != `{t,f}` {
		t.Fatalf("BoolArray = %v, %v", v, err)
	}
	if v, err := (TextArray{"tcp", `a"b\c`}).Value(); err != nil || v != `{"tcp","a\"b\\c"}` {
		t.Fatalf("TextArray = %v, %v", v, err)
	}
	s := "{1,-2}"
	if v, err := (NullableTextArray{&s, nil}).Value(); err != nil || v != `{"{1,-2}",NULL}` {
		t.Fatalf("NullableTextArray = %v, %v", v, err)
	}
	if v, err := (ByteaArray{}).Value(); err != nil || v != `{}` {
		t.Fatalf("empty ByteaArray = %v, %v", v, err)
	}
}

func TestTimestamptzArrayTruncatesToMicroseconds(t *testing.T) {
	plusTwo := time.FixedZone("UTC+2", 2*3600)
	inputs := TimestamptzArray{
		time.Date(2026, 12, 26, 15, 0, 1, 123456000, time.UTC),
		time.Date(2026, 12, 26, 15, 0, 1, 123456499, time.UTC),
		time.Date(2026, 12, 26, 15, 0, 1, 123456500, time.UTC),
		time.Date(2026, 12, 26, 15, 0, 1, 999999999, time.UTC),
		time.Date(2026, 12, 26, 17, 0, 1, 123456789, plusTwo),
		time.Time{},
	}
	want := `{"2026-12-26T15:00:01.123456Z","2026-12-26T15:00:01.123456Z","2026-12-26T15:00:01.123456Z","2026-12-26T15:00:01.999999Z","2026-12-26T15:00:01.123456Z","0001-01-01T00:00:00Z"}`
	got, err := inputs.Value()
	if err != nil {
		t.Fatalf("TimestamptzArray.Value() error = %v", err)
	}
	if got != want {
		t.Fatalf("TimestamptzArray.Value() = %s, want %s", got, want)
	}
}

func TestNullableTimestamptzArrayKeepsNullsAndTruncates(t *testing.T) {
	ts := time.Date(2026, 12, 26, 15, 0, 1, 123456789, time.UTC)
	got, err := NullableTimestamptzArray{&ts, nil}.Value()
	if want := `{"2026-12-26T15:00:01.123456Z",NULL}`; err != nil || got != want {
		t.Fatalf("NullableTimestamptzArray.Value() = %v, %v, want %s", got, err, want)
	}
	if got, err := (NullableTimestamptzArray{}).Value(); err != nil || got != "{}" {
		t.Fatalf("empty NullableTimestamptzArray = %v, %v", got, err)
	}
}
