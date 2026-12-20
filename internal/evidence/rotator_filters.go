package evidence

import (
	"strings"
	"time"

	"maglane/internal/domain"

	"gorm.io/gorm"
)

// Only add joins for requested filters. Keep every check-specific predicate
// on the same workspace, protocol and config key as the alive evidence.
func applyRotatorFilters(q *gorm.DB, f domain.RotatorFilters) *gorm.DB {
	if len(f.Locations) > 0 {
		var clauses []string
		var countries []string
		var args []any
		for _, loc := range f.Locations {
			if loc.City == "" && loc.Region == "" {
				countries = append(countries, loc.Country)
				continue
			}
			condition := "LOWER(proxies.country) = ?"
			args = append(args, loc.Country)
			if loc.Region != "" {
				condition += " AND LOWER(proxies.region) = ?"
				args = append(args, loc.Region)
			}
			if loc.City != "" {
				condition += " AND LOWER(proxies.city) = ?"
				args = append(args, loc.City)
			}
			clauses = append(clauses, "("+condition+")")
		}
		if len(countries) > 0 {
			clauses = append(clauses, "LOWER(proxies.country) IN ?")
			args = append(args, countries)
		}
		q = q.Where("("+strings.Join(clauses, " OR ")+")", args...)
	}
	if len(f.ISPs) > 0 {
		q = q.Joins("LEFT JOIN abuseipdb_checks abuse ON abuse.proxy_id = proxies.id")
		escape := strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")
		var clauses []string
		var args []any
		for _, isp := range f.ISPs {
			pattern := "%" + escape.Replace(isp) + "%"
			clauses = append(clauses, "LOWER(proxies.isp) LIKE ? ESCAPE '!' OR LOWER(abuse.isp) LIKE ? ESCAPE '!'")
			args = append(args, pattern, pattern)
		}
		q = q.Where("("+strings.Join(clauses, " OR ")+")", args...)
	}
	if len(f.TagIDs) > 0 {
		// The assignment primary key is unique per workspace, route and tag.
		q = q.Where(`(SELECT COUNT(*) FROM proxy_tag_assignments ta
   WHERE ta.workspace_id = up.workspace_id AND ta.proxy_id = up.proxy_id
   AND ta.proxy_tag_id IN ?) = ?`, f.TagIDs, len(f.TagIDs))
	}
	if len(f.Types) > 0 {
		q = q.Where("LOWER(proxies.estimated_type) IN ?", f.Types)
	}
	if len(f.AnonymityLevels) > 0 {
		q = q.Joins("JOIN anonymity_levels al ON al.id = pls.level_id").Where("LOWER(al.name) IN ?", f.AnonymityLevels)
	}
	if len(f.Ports) > 0 {
		q = q.Where("proxies.port IN ?", f.Ports)
	}
	if f.HasAuth != nil {
		q = q.Where("(COALESCE(up.username, '') <> '' AND COALESCE(up.password, '') <> '') = ?", *f.HasAuth)
	}
	if f.MaxResponseTimeMS != nil {
		q = q.Where("pls.response_time <= ?", *f.MaxResponseTimeMS)
	}
	if f.MaxCheckAgeMinutes != nil {
		now := q.NowFunc().UTC()
		q = q.Where("pls.checked_at BETWEEN ? AND ?", now.Add(-time.Duration(*f.MaxCheckAgeMinutes)*time.Minute), now)
	}
	return q
}
