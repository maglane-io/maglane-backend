package config

import (
	"os"
	"slices"
	"strconv"
	"strings"

	"maglane/internal/platform/envvar"
)

const envStrictSecretValidation = "STRICT_SECRET_VALIDATION"
const (
	envAppEnvironment     = "APP_ENV"
	envRuntimeEnvironment = "ENVIRONMENT"
	envGoEnvironment      = "GO_ENV"
	envMaglaneEnvironment = "MAGLANE_ENV"
)

func StrictSecretValidationEnabled() bool {
	defaultValue := InProductionMode || RuntimeEnvironmentIndicatesProduction()

	raw, exists := os.LookupEnv(envStrictSecretValidation)
	if !exists {
		return defaultValue
	}

	parsed, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return defaultValue
	}

	return parsed
}

func RuntimeEnvironmentIndicatesProduction() bool {
	for _, key := range []string{envAppEnvironment, envRuntimeEnvironment, envGoEnvironment} {
		value := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
		switch value {
		case "prod", "production":
			return true
		}
	}
	value := strings.ToLower(strings.TrimSpace(envvar.GetRenamed(envMaglaneEnvironment)))
	return value == "prod" || value == "production"
}

// IsPlaceholderSecret compares a configured value with the caller's known
// placeholders, ignoring case and all characters outside ASCII letters and digits.
func IsPlaceholderSecret(secret string, placeholders ...string) bool {
	var normalized strings.Builder
	normalized.Grow(len(secret))
	for _, r := range strings.ToLower(strings.TrimSpace(secret)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			normalized.WriteRune(r)
		}
	}
	return normalized.Len() > 0 && slices.Contains(placeholders, normalized.String())
}
