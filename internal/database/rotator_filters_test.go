package database

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"

	"gorm.io/gorm"
)

func TestRotatorFilters(t *testing.T) {
	db := setupRotatingProxyTestDB(t)
	if err := db.AutoMigrate(&domain.ProxyTag{}, &domain.ProxyTagAssignment{}, &domain.AbuseIPDBCheck{}, &domain.AnonymityLevel{}); err != nil {
		t.Fatal(err)
	}
	exerciseRotatorFilters(t, db)
}

func TestRotatorFiltersPostgres(t *testing.T) {
	exerciseRotatorFilters(t, setupProxyIngestionPostgresTest(t))
}

func exerciseRotatorFilters(t *testing.T, db *gorm.DB) {
	t.Helper()
	create := func(v any) {
		t.Helper()
		if err := db.Create(v).Error; err != nil {
			t.Fatal(err)
		}
	}
	w, other := domain.Workspace{Name: "one"}, domain.Workspace{Name: "two"}
	create(&w)
	create(&other)
	create(&domain.Protocol{ID: 1, Name: "http"})
	create(&domain.AnonymityLevel{ID: 1, Name: "elite"})
	for i, owner := range []uint{w.ID, w.ID, other.ID} {
		create(&domain.ProxyTag{ID: uint64(i + 1), Name: fmt.Sprint(i), WorkspaceID: owner})
	}
	for id := uint64(1); id <= 3; id++ {
		p := domain.Proxy{ID: id, IP: fmt.Sprintf("192.0.2.%d", id), Port: 8080, Country: "Austria", EstimatedType: "ISP",
			ProxyGeo: domain.ProxyGeo{City: "Vienna", Region: "Vienna", ISP: "Test_100% Fiber"}}
		up := domain.ManagedProxy{WorkspaceID: w.ID, ProxyID: id}
		latest := domain.ProxyLatestStatistic{ProxyID: id, ProtocolID: 1, Alive: true, StatisticID: id, CheckedAt: time.Now().UTC(), ResponseTime: 150}
		switch id {
		case 1:
			up.Username, up.Password = "user", "pass"
			latest.LevelID = new(1)
		case 2:
			p.City, p.Region, p.ISP = "Graz", "Styria", ""
			latest.CheckedAt = latest.CheckedAt.Add(-time.Hour)
		case 3:
			p.Country, p.ISP, p.EstimatedType, p.Port = "USA", "TestA1000", "Mobile", 3128
			latest.ResponseTime = 151
		}
		create(&p)
		create(&up)
		create(&latest)
		create(&domain.ProxyTagAssignment{WorkspaceID: w.ID, ProxyID: id, ProxyTagID: 1})
	}
	create(&domain.ProxyReputation{ProxyID: 1, Kind: "overall", Score: 80, Label: "good"})
	create(&domain.AbuseIPDBCheck{ProxyID: 2, ISP: "Other provider"})
	create(&domain.ProxyTagAssignment{WorkspaceID: w.ID, ProxyID: 1, ProxyTagID: 2})
	create(&domain.ManagedProxy{WorkspaceID: other.ID, ProxyID: 2})
	create(&domain.ProxyTagAssignment{WorkspaceID: other.ID, ProxyID: 2, ProxyTagID: 3})
	if _, err := CreateRotatingProxy(w.ID, dto.RotatingProxyCreateRequest{Name: "foreign", Protocol: "http", Filters: dto.RotatorFilters{TagIDs: []uint64{3}}}); !errors.Is(err, ErrProxyTagNotFound) {
		t.Fatalf("foreign tag: %v", err)
	}
	cases := []struct {
		name    string
		filters dto.RotatorFilters
		want    int
	}{
		{"default", dto.RotatorFilters{}, 3},
		{"locations", dto.RotatorFilters{Locations: []dto.RotatorLocation{{Country: " Austria ", City: "VIENNA"}, {Country: "usa"}}}, 2},
		{"region", dto.RotatorFilters{Locations: []dto.RotatorLocation{{Country: "Austria", Region: "Styria"}}}, 1},
		{"unknown", dto.RotatorFilters{Locations: []dto.RotatorLocation{{Country: "Austria", City: "unknown"}}}, 0},
		{"providers", dto.RotatorFilters{ISPs: []string{"_100%", "Other"}}, 2},
		{"all tags", dto.RotatorFilters{TagIDs: []uint64{1, 2, 2}}, 1},
		{"types", dto.RotatorFilters{Types: []string{"Mobile"}}, 1},
		{"anonymous", dto.RotatorFilters{AnonymityLevels: []string{"Elite"}}, 1},
		{"ports", dto.RotatorFilters{Ports: []int{3128}}, 1},
		{"open", dto.RotatorFilters{HasAuth: new(false)}, 2},
		{"latency", dto.RotatorFilters{MaxResponseTimeMS: new(150)}, 2},
		{"fresh", dto.RotatorFilters{MaxCheckAgeMinutes: new(5)}, 2},
		{"score", dto.RotatorFilters{MinReputationScore: new(81)}, 0},
		{"combined", dto.RotatorFilters{Locations: []dto.RotatorLocation{{Country: "Austria", City: "Vienna"}}, ISPs: []string{"fiber"}, TagIDs: []uint64{2, 1}, Types: []string{"isp"}, AnonymityLevels: []string{"elite"}, Ports: []int{8080}, HasAuth: new(true), MaxResponseTimeMS: new(150), MaxCheckAgeMinutes: new(5), MinReputationScore: new(80)}, 1},
	}
	expected := map[uint64]dto.RotatingProxy{}
	var combined uint64
	for _, tc := range cases {
		saved, err := CreateRotatingProxy(w.ID, dto.RotatingProxyCreateRequest{Name: tc.name, Protocol: "http", Filters: tc.filters, AuthRequired: true, AuthUsername: "listener", AuthPassword: "secret"})
		if err != nil || saved.AliveProxyCount != tc.want {
			t.Fatalf("%s: got %+v err=%v want count %d", tc.name, saved, err, tc.want)
		}
		expected[saved.ID] = *saved
		combined = saved.ID
	}
	rows, err := ListRotatingProxies(w.ID)
	if err != nil || len(rows) != len(cases) {
		t.Fatal(rows, err)
	}
	for _, row := range rows {
		want := expected[row.ID]
		if row.AliveProxyCount != want.AliveProxyCount || !reflect.DeepEqual(row.Filters, want.Filters) {
			t.Fatalf("listing %s: got %+v want %+v", row.Name, row, want)
		}
	}
	for range 2 {
		next, err := GetNextRotatingProxy(w.ID, combined)
		if err != nil || next.ProxyID != 1 || !next.HasAuth {
			t.Fatal(next, err)
		}
	}
	if err := db.Where("workspace_id=? AND proxy_tag_id=?", w.ID, 2).Delete(&domain.ProxyTagAssignment{}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := GetNextRotatingProxy(w.ID, combined); !errors.Is(err, ErrRotatingProxyNoAliveProxies) {
		t.Fatalf("lost required tag: %v", err)
	}

	if err := ReplaceRotatorFilters(other.ID, combined, dto.RotatorFilters{}); !errors.Is(err, ErrRotatingProxyNotFound) {
		t.Fatalf("cross-workspace edit: %v", err)
	}
	if err := ReplaceRotatorFilters(w.ID, combined, dto.RotatorFilters{Ports: []int{3128}}); err != nil {
		t.Fatal(err)
	}
	updated, err := GetRotatingProxyByID(combined)
	if err != nil || updated.AuthPassword != "secret" || updated.ListenPort != expected[combined].ListenPort || updated.LastProxyID == nil || *updated.LastProxyID != 1 {
		t.Fatalf("edit changed listener or cursor: %+v %v", updated, err)
	}
	next, err := GetNextRotatingProxy(w.ID, combined)
	if err != nil || next.ProxyID != 3 {
		t.Fatalf("new policy ignored: %+v %v", next, err)
	}
	if err := ReplaceRotatorFilters(w.ID, combined, dto.RotatorFilters{}); err != nil {
		t.Fatal(err)
	}
	next, err = GetNextRotatingProxy(w.ID, combined)
	if err != nil || next.ProxyID != 1 {
		t.Fatalf("clear filters: %+v %v", next, err)
	}
}
