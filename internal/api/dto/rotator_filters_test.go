package dto

import (
	"errors"
	"testing"
)

func TestRotatorFiltersRejectInvalidValues(t *testing.T) {
	for _, f := range []RotatorFilters{
		{Locations: []RotatorLocation{{City: "Paris"}}}, {ISPs: []string{" "}}, {Types: []string{"a\x00b"}},
		{ISPs: make([]string, 33)}, {TagIDs: []uint64{0}}, {Ports: []int{65536}}, {Ports: []int{0}},
		{MaxResponseTimeMS: new(0)}, {MaxCheckAgeMinutes: new(-1)}, {MinReputationScore: new(101)},
	} {
		if err := f.Normalize(); !errors.Is(err, ErrRotatorFilters) {
			t.Errorf("accepted %+v", f)
		}
	}
}
