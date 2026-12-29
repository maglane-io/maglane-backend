package pg

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestResolveDBSSLMode(t *testing.T) {
	t.Run("defaults to require", func(t *testing.T) {
		t.Setenv("DB_SSLMODE", "")
		if got := resolveDBSSLMode(); got != "require" {
			t.Fatalf("resolveDBSSLMode() = %q, want %q", got, "require")
		}
	})

	t.Run("allows disable", func(t *testing.T) {
		t.Setenv("DB_SSLMODE", "disable")
		if got := resolveDBSSLMode(); got != "disable" {
			t.Fatalf("resolveDBSSLMode() = %q, want %q", got, "disable")
		}
	})

	t.Run("invalid value falls back to require", func(t *testing.T) {
		t.Setenv("DB_SSLMODE", "invalid")
		if got := resolveDBSSLMode(); got != "require" {
			t.Fatalf("resolveDBSSLMode() = %q, want %q", got, "require")
		}
	})
}

// clearLibpqEnv keeps the developer's own libpq settings out of ParseConfig.
func clearLibpqEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGSERVICE", "PGSERVICEFILE", "PGOPTIONS"} {
		t.Setenv(name, "")
		os.Unsetenv(name)
	}
	t.Setenv("PGPASSFILE", filepath.Join(t.TempDir(), "none"))
}

func parseBuiltDSN(t *testing.T) *pgx.ConnConfig {
	t.Helper()
	config, err := pgx.ParseConfig(BuildDSN())
	if err != nil {
		t.Fatalf("pgx rejected the built DSN: %v", err)
	}
	return config
}

func TestBuildDSNDefaultsRoundTrip(t *testing.T) {
	clearLibpqEnv(t)
	for _, name := range []string{"DB_HOST", "DB_PORT", "DB_NAME", "DB_USERNAME", "DB_PASSWORD"} {
		t.Setenv(name, "")
		os.Unsetenv(name)
	}
	t.Setenv("DB_SSLMODE", "disable")
	config := parseBuiltDSN(t)
	if config.Host != "localhost" || config.Port != 5434 || config.Database != "maglane" || config.User != "maglane_user" || config.Password != "" {
		t.Fatalf("defaults parsed as host=%q port=%d database=%q user=%q password=%q",
			config.Host, config.Port, config.Database, config.User, config.Password)
	}
}

func TestBuildDSNRoundTripsSpecialCharacters(t *testing.T) {
	clearLibpqEnv(t)
	t.Setenv("DB_PORT", "6543")
	t.Setenv("DB_SSLMODE", "disable")
	for _, value := range []string{
		"", "plain", "two words", "tab\tinside", `it's`, `'`, "'open", `close'`, `a'b'c`,
		`back\slash`, `trailing\`, `double\\backslash`, `\'`, `\\'`, `'a' b'c'`,
		`x dbname=other host=elsewhere`, `sslmode=require`, `p=q&r?s#t%u"v$w`, "pässwörd",
	} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("DB_PASSWORD", value)
			if value != "" {
				t.Setenv("DB_HOST", "/run/"+value)
				t.Setenv("DB_USERNAME", value)
				t.Setenv("DB_NAME", value)
			}
			config := parseBuiltDSN(t)
			if config.Password != value {
				t.Errorf("password = %q, want %q", config.Password, value)
			}
			if value == "" {
				if config.Database != "maglane" {
					t.Errorf("an empty password took the database name: database = %q", config.Database)
				}
				return
			}
			if config.Host != "/run/"+value || config.User != value || config.Database != value || config.Port != 6543 {
				t.Errorf("host=%q user=%q database=%q port=%d, want every value to be %q", config.Host, config.User, config.Database, config.Port, value)
			}
		})
	}
}

// Before values were quoted, an operator could only pass a space or an empty
// password by quoting it in the environment, and stray whitespace around a
// value was ignored. Those installations must keep connecting.
func TestBuildDSNKeepsValuesThatWorkedUnquoted(t *testing.T) {
	clearLibpqEnv(t)
	t.Setenv("DB_SSLMODE", "disable")
	for _, tc := range []struct{ raw, want string }{
		{`''`, ""},
		{`'two words'`, "two words"},
		{`'it\'s'`, "it's"},
		{`'trailing\\'`, `trailing\`},
		{`' padded '`, " padded "},
		{"secret\n", "secret"},
		{" secret\t", "secret"},
		{`it's`, `it's`},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			t.Setenv("DB_PORT", " 5432\n")
			t.Setenv("DB_PASSWORD", tc.raw)
			t.Setenv("DB_NAME", tc.raw)
			config := parseBuiltDSN(t)
			if config.Password != tc.want || config.Database != tc.want || config.Port != 5432 {
				t.Fatalf("password=%q database=%q port=%d, want %q", config.Password, config.Database, config.Port, tc.want)
			}
		})
	}
}
