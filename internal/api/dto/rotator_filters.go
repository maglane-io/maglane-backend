package dto

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

var ErrRotatorFilters = errors.New("invalid rotating proxy filters")

// A location matches the entire country unless a region or city narrows it.
type RotatorLocation struct {
	Country string `json:"country"`
	Region  string `json:"region,omitempty"`
	City    string `json:"city,omitempty"`
}

type RotatorFilters struct {
	Locations          []RotatorLocation `json:"locations,omitempty"`
	ISPs               []string          `json:"isps,omitempty"`
	TagIDs             []uint64          `json:"tag_ids,omitempty"`
	Types              []string          `json:"types,omitempty"`
	AnonymityLevels    []string          `json:"anonymity_levels,omitempty"`
	Ports              []int             `json:"ports,omitempty"`
	HasAuth            *bool             `json:"has_auth,omitempty"`
	MaxResponseTimeMS  *int              `json:"max_response_time_ms,omitempty"`
	MaxCheckAgeMinutes *int              `json:"max_check_age_minutes,omitempty"`
	MinReputationScore *int              `json:"min_reputation_score,omitempty"`
}

// A misspelled condition must not silently broaden the pool.
func (f *RotatorFilters) UnmarshalJSON(data []byte) error {
	type fields RotatorFilters
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	return decoder.Decode((*fields)(f))
}

func filterText(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func validFilterText(s string) bool {
	return s != "" && utf8.RuneCountInString(s) <= 128 && strings.IndexFunc(s, unicode.IsControl) == -1
}

// Normalize before persistence so equivalent selections share pool counts.
// Reject invalid filters instead of silently widening a pool.
func (f *RotatorFilters) Normalize() error {
	if len(f.Locations) > 256 || len(f.ISPs) > 32 || len(f.TagIDs) > 64 || len(f.Ports) > 128 || len(f.Types) > 32 || len(f.AnonymityLevels) > 16 {
		return fmt.Errorf("%w: too many filter values", ErrRotatorFilters)
	}
	for i, loc := range f.Locations {
		loc.Country, loc.Region, loc.City = filterText(loc.Country), filterText(loc.Region), filterText(loc.City)
		if !validFilterText(loc.Country) || loc.Region != "" && !validFilterText(loc.Region) || loc.City != "" && !validFilterText(loc.City) {
			return fmt.Errorf("%w: each location needs a country and names up to 128 characters", ErrRotatorFilters)
		}
		f.Locations[i] = loc
	}
	slices.SortFunc(f.Locations, func(a, b RotatorLocation) int {
		if a.Country != b.Country {
			return strings.Compare(a.Country, b.Country)
		}
		if a.Region != b.Region {
			return strings.Compare(a.Region, b.Region)
		}
		return strings.Compare(a.City, b.City)
	})
	f.Locations = slices.Compact(f.Locations)
	for _, values := range []*[]string{&f.ISPs, &f.Types, &f.AnonymityLevels} {
		for i, s := range *values {
			s = filterText(s)
			if !validFilterText(s) {
				return fmt.Errorf("%w: use nonempty names up to 128 characters", ErrRotatorFilters)
			}
			(*values)[i] = s
		}
		slices.Sort(*values)
		*values = slices.Compact(*values)
	}
	slices.Sort(f.TagIDs)
	f.TagIDs = slices.Compact(f.TagIDs)
	for _, id := range f.TagIDs {
		if id == 0 || id > 1<<53-1 {
			return fmt.Errorf("%w: invalid tag ID", ErrRotatorFilters)
		}
	}
	slices.Sort(f.Ports)
	f.Ports = slices.Compact(f.Ports)
	for _, p := range f.Ports {
		if p < 1 || p > 65535 {
			return fmt.Errorf("%w: ports must be between 1 and 65535", ErrRotatorFilters)
		}
	}
	for _, limit := range []struct {
		name     string
		value    *int
		min, max int
	}{
		{"response time (ms)", f.MaxResponseTimeMS, 1, 65535},
		{"check age (minutes)", f.MaxCheckAgeMinutes, 1, 525600},
		{"reputation score", f.MinReputationScore, 0, 100},
	} {
		if limit.value != nil && (*limit.value < limit.min || *limit.value > limit.max) {
			return fmt.Errorf("%w: %s must be between %d and %d", ErrRotatorFilters, limit.name, limit.min, limit.max)
		}
	}
	return nil
}
