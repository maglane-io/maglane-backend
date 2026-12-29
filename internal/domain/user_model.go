package domain

import "time"

var defaultProxyListColumns = []string{
	"alive",
	"ip_port",
	"tags",
	"response_time",
	"estimated_type",
	"country",
	"reputation",
	"latest_check",
	"actions",
}

var defaultScrapeSourceListColumns = []string{
	"url",
	"proxy_count",
	"health",
	"actions",
}

var validProxyListColumns = map[string]struct{}{
	"alive":           {},
	"health_overall":  {},
	"health_http":     {},
	"health_https":    {},
	"health_socks4":   {},
	"health_socks5":   {},
	"ip":              {},
	"ip_port":         {},
	"port":            {},
	"response_time":   {},
	"estimated_type":  {},
	"country":         {},
	"tags":            {},
	"reputation":      {},
	"latest_check":    {},
	"check_now":       {},
	"actions":         {},
	"actions_buttons": {},
}

var validScrapeSourceListColumns = map[string]struct{}{
	"actions_buttons": {},
	"url":             {},
	"proxy_count":     {},
	"alive_count":     {},
	"health":          {},
	"robots_check":    {},
	"scrape_now":      {},
	"actions":         {},
}

type User struct {
	ID       uint   `gorm:"primaryKey;autoIncrement"`
	Email    string `gorm:"not null;size:255"`
	Password string `gorm:"not null;size:100" json:"-"`
	Role     string `gorm:"not null;default:'user';check:role IN ('user', 'admin')"`

	// Legacy settings remain readable during workspace migration. New writes use
	// Workspace and WorkspaceMemberPreference.
	HTTPProtocol               bool       `gorm:"not null;default:false"`
	HTTPSProtocol              bool       `gorm:"not null;default:true"`
	SOCKS4Protocol             bool       `gorm:"not null;default:false"`
	SOCKS5Protocol             bool       `gorm:"not null;default:false"`
	Timeout                    uint16     `gorm:"not null;default:7500"`
	Retries                    uint8      `gorm:"not null;default:2"`
	UseHttpsForSocks           bool       `gorm:"not null;default:true"`
	TransportProtocol          string     `gorm:"not null;default:'tcp'"`
	AutoRemoveFailingProxies   bool       `gorm:"not null;default:false"`
	AutoRemoveFailureThreshold uint8      `gorm:"not null;default:3"`
	ProxyListColumns           StringList `gorm:"type:jsonb;default:'[]'"`
	ScrapeSourceProxyColumns   StringList `gorm:"type:jsonb;default:'[]'"`
	ScrapeSourceListColumns    StringList `gorm:"type:jsonb;default:'[]'"`

	Memberships []WorkspaceMembership `gorm:"foreignKey:UserID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;"`
	CreatedAt   time.Time             `gorm:"autoCreateTime"`
}

func NormalizeProxyListColumns(columns []string) []string {
	return normalizeColumns(columns, defaultProxyListColumns, validProxyListColumns, canonicalProxyListColumn)
}

func NormalizeScrapeSourceProxyColumns(columns []string) []string {
	return NormalizeProxyListColumns(columns)
}

func NormalizeScrapeSourceListColumns(columns []string) []string {
	return normalizeColumns(columns, defaultScrapeSourceListColumns, validScrapeSourceListColumns, canonicalScrapeSourceListColumn)
}

func normalizeColumns(columns, defaults []string, valid map[string]struct{}, canonicalize func(string) string) []string {
	seen := make(map[string]struct{}, len(columns))
	normalized := make([]string, 0, len(columns))
	for _, column := range columns {
		canonical := canonicalize(column)
		if _, exists := valid[canonical]; !exists {
			continue
		}
		if _, duplicate := seen[canonical]; duplicate {
			continue
		}
		seen[canonical] = struct{}{}
		normalized = append(normalized, canonical)
	}
	if len(normalized) == 0 {
		return append([]string(nil), defaults...)
	}
	return normalized
}

func canonicalScrapeSourceListColumn(column string) string {
	if column == "details" {
		return "actions"
	}
	return column
}

func canonicalProxyListColumn(column string) string {
	switch column {
	case "alive_ratio_overall":
		return "health_overall"
	case "alive_ratio_http":
		return "health_http"
	case "alive_ratio_https":
		return "health_https"
	case "alive_ratio_socks4":
		return "health_socks4"
	case "alive_ratio_socks5":
		return "health_socks5"
	default:
		return column
	}
}
