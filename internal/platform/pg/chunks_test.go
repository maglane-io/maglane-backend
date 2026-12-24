package pg

import "testing"

func TestUint64ArrayLiteral(t *testing.T) {
	cases := []struct {
		name string
		in   []uint64
		want string
	}{
		{name: "nil", in: nil, want: "{}"},
		{name: "empty", in: []uint64{}, want: "{}"},
		{name: "single", in: []uint64{42}, want: "{42}"},
		{name: "multiple", in: []uint64{1, 2, 18446744073709551615}, want: "{1,2,18446744073709551615}"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Uint64ArrayLiteral(tc.in); got != tc.want {
				t.Fatalf("Uint64ArrayLiteral(%v) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestUintArrayLiteral(t *testing.T) {
	cases := []struct {
		name string
		in   []uint
		want string
	}{
		{name: "nil", in: nil, want: "{}"},
		{name: "empty", in: []uint{}, want: "{}"},
		{name: "single", in: []uint{7}, want: "{7}"},
		{name: "multiple", in: []uint{1, 2, 4294967295}, want: "{1,2,4294967295}"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := UintArrayLiteral(tc.in); got != tc.want {
				t.Fatalf("UintArrayLiteral(%v) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
