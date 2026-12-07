package judgestore

import (
	"slices"
	"strings"
	"testing"
)

func TestNormalizeDefaultJudges(t *testing.T) {
	blocked := func(raw string) bool { return strings.Contains(raw, "blocked.example.test") }
	got := normalizeDefaultJudges([]DefaultJudge{
		{URL: "  https://judge.example.test/judge.php ", Regex: "default"},
		{URL: "", Regex: "default"},
		{URL: "https://blocked.example.test/", Regex: "default"},
		{URL: "https://judge.example.test/judge.php", Regex: "other"},
		{URL: "http://azenv.example.test", Regex: "custom"},
		{URL: "http://bad host/", Regex: "default"},
	}, blocked)
	want := []DefaultJudge{
		{URL: "https://judge.example.test/judge.php", Regex: "default"},
		{URL: "http://azenv.example.test", Regex: "custom"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("normalizeDefaultJudges = %#v, want %#v", got, want)
	}
}
