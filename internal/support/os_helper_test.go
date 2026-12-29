package support

import "testing"

func TestGetEnv(t *testing.T) {
	t.Setenv("MAGLANE_TEST_ENV", "value")
	if got := GetEnv("MAGLANE_TEST_ENV", "fallback"); got != "value" {
		t.Fatalf("GetEnv returned %s, want value", got)
	}

	if got := GetEnv("MAGLANE_TEST_ENV_MISSING", "fallback"); got != "fallback" {
		t.Fatalf("GetEnv returned %s, want fallback", got)
	}
}

func TestGetEnvBool(t *testing.T) {
	t.Setenv("MAGLANE_TEST_BOOL", "true")
	if got := GetEnvBool("MAGLANE_TEST_BOOL", false); got != true {
		t.Fatalf("GetEnvBool returned %t, want true", got)
	}

	t.Setenv("MAGLANE_TEST_BOOL", "false")
	if got := GetEnvBool("MAGLANE_TEST_BOOL", true); got != false {
		t.Fatalf("GetEnvBool returned %t, want false", got)
	}

	if got := GetEnvBool("MAGLANE_TEST_BOOL_MISSING", true); got != true {
		t.Fatalf("GetEnvBool returned %t, want true fallback", got)
	}
}
