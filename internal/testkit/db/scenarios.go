package testdb

import (
	"fmt"
	"time"

	"testing"

	"gorm.io/gorm"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/evidence"
)

// CheckerProfiles returns the checker settings of the evidence scenario: HTTP
// only, a one-second timeout, no retries, over TCP.
func CheckerProfiles() *dto.CheckerSettings {
	w := domain.Workspace{HTTPProtocol: true, Timeout: 1000, Retries: 0, TransportProtocol: "tcp"}
	s := w.DefaultCheckerSettings()
	return s
}

// SeedCheckerEvidence is the shared checker-evidence scenario. It creates the
// four checker protocols, one judge, and two workspaces that manage the same
// route with different judge validation: the first accepts the response
// "accepted", the second expects "different". It returns the accepting
// workspace, the rejecting workspace, the route and the judge.
func SeedCheckerEvidence(t testing.TB, db *gorm.DB) (domain.Workspace, domain.Workspace, domain.Proxy, domain.Judge) {
	t.Helper()
	for i, name := range domain.CheckerProtocols {
		if err := db.Create(&domain.Protocol{ID: i + 1, Name: name}).Error; err != nil {
			t.Fatal(err)
		}
	}
	judge := domain.Judge{FullString: "http://127.0.0.1:8080/"}
	if err := db.Create(&judge).Error; err != nil {
		t.Fatal(err)
	}
	a, b := domain.Workspace{Name: "Accept", CheckerConfig: CheckerProfiles()}, domain.Workspace{Name: "Reject", CheckerConfig: CheckerProfiles()}
	if err := db.Create(&a).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&b).Error; err != nil {
		t.Fatal(err)
	}
	for id, regex := range map[uint]string{a.ID: "accepted", b.ID: "different"} {
		if err := db.Create(&domain.WorkspaceJudge{WorkspaceID: id, JudgeID: judge.ID, Regex: regex}).Error; err != nil {
			t.Fatal(err)
		}
	}
	proxy := domain.Proxy{IP: "192.0.2.1", Port: 8080}
	if err := db.Create(&proxy).Error; err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint{a.ID, b.ID} {
		if err := db.Create(&domain.ManagedProxy{WorkspaceID: id, ProxyID: proxy.ID}).Error; err != nil {
			t.Fatal(err)
		}
	}
	return a, b, proxy, judge
}

// SeedAlertCheckRoute is the route of the alert measurement scenario: the HTTP
// and HTTPS protocols, judge 1, and one route without a managing workspace.
func SeedAlertCheckRoute(t *testing.T, db *gorm.DB) domain.Proxy {
	t.Helper()
	alertMust(t, db.Create(&domain.Protocol{ID: 1, Name: "http"}).Error)
	alertMust(t, db.Create(&domain.Protocol{ID: 2, Name: "https"}).Error)
	alertMust(t, db.Create(&domain.Judge{ID: 1, FullString: "https://judge.example.com"}).Error)
	proxy := domain.Proxy{IP: "1.2.3.4", Port: 8080}
	alertMust(t, db.Create(&proxy).Error)
	return proxy
}

// SeedAlertChecks records count checks of the route at the given time. Each
// carries one workspace verdict (alive, under the configuration key) and the
// opposite aggregate result, so a reader that ignores workspace attribution
// sees the wrong answer.
func SeedAlertChecks(t *testing.T, db *gorm.DB, proxy domain.Proxy, workspaceID uint, key string, alive bool, count int, now time.Time) {
	t.Helper()
	rows := make([]domain.ProxyStatistic, count)
	for i := range rows {
		rows[i] = domain.ProxyStatistic{ProxyID: proxy.ID, ProtocolID: 1, JudgeID: 1, Alive: !alive, ResponseTime: 120, TransportProtocol: "tcp", CreatedAt: now, CheckEvidence: []domain.WorkspaceCheckEvidence{{WorkspaceID: workspaceID, ConfigKey: key, Alive: alive}}}
	}
	_, err := evidence.PrepareProxyStatisticsForInsert(db, rows, nil)
	alertMust(t, err)
	alertMust(t, db.Create(&rows).Error)
}

func alertMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// EnsureConfigID registers a checker key, keeping legacy evidence at ID zero.
func EnsureConfigID(t testing.TB, db *gorm.DB, workspaceID uint, key string) int32 {
	t.Helper()
	if workspaceID == 0 || key == "" {
		return 0
	}
	ids, err := evidence.EnsureCheckerConfigIDs(db, []evidence.CheckerConfigKey{{WorkspaceID: workspaceID, ConfigKey: key}})
	if err != nil {
		t.Fatal(err)
	}
	return ids[evidence.CheckerConfigKey{WorkspaceID: workspaceID, ConfigKey: key}]
}

// EnsureWorkspaceConfigIDs persists the config IDs for the workspace default keys.
func EnsureWorkspaceConfigIDs(t testing.TB, db *gorm.DB, ws *domain.Workspace) {
	t.Helper()
	ws.CheckerHTTPConfigID = EnsureConfigID(t, db, ws.ID, ws.CheckerHTTPKey)
	ws.CheckerHTTPSConfigID = EnsureConfigID(t, db, ws.ID, ws.CheckerHTTPSKey)
	ws.CheckerSOCKS4ConfigID = EnsureConfigID(t, db, ws.ID, ws.CheckerSOCKS4Key)
	ws.CheckerSOCKS5ConfigID = EnsureConfigID(t, db, ws.ID, ws.CheckerSOCKS5Key)
	if ws.CheckerHTTPConfigID == 0 && ws.CheckerHTTPSConfigID == 0 && ws.CheckerSOCKS4ConfigID == 0 && ws.CheckerSOCKS5ConfigID == 0 {
		return
	}
	if err := db.Model(&domain.Workspace{}).Where("id = ?", ws.ID).Updates(map[string]any{
		"checker_http_config_id":   ws.CheckerHTTPConfigID,
		"checker_https_config_id":  ws.CheckerHTTPSConfigID,
		"checker_socks4_config_id": ws.CheckerSOCKS4ConfigID,
		"checker_socks5_config_id": ws.CheckerSOCKS5ConfigID,
	}).Error; err != nil {
		t.Fatal(err)
	}
}

// SeedLatestEvidence creates current, superseded, dirty, legacy and unowned results
// for the dashboard and database read tests.
func SeedLatestEvidence(t testing.TB, db *gorm.DB) []domain.Workspace {
	t.Helper()
	for i, name := range append(append([]string{}, domain.CheckerProtocols[:]...), "future") {
		if err := db.Create(&domain.Protocol{ID: i + 1, Name: name}).Error; err != nil {
			t.Fatal(err)
		}
	}
	for i, name := range []string{"elite", "anonymous", "transparent"} {
		if err := db.Create(&domain.AnonymityLevel{ID: i + 1, Name: name}).Error; err != nil {
			t.Fatal(err)
		}
	}
	for i := uint(1); i <= 2; i++ {
		if err := db.Create(&domain.Judge{ID: i, FullString: fmt.Sprintf("http://judge-%d.example.test/", i)}).Error; err != nil {
			t.Fatal(err)
		}
	}
	workspaces := []domain.Workspace{
		{Name: "Owner A", CheckerGeneration: 1, CheckerHTTPKey: "http-a", CheckerHTTPSKey: "https-a", CheckerSOCKS5Key: "socks5-a"},
		{Name: "Owner B", CheckerGeneration: 1, CheckerHTTPKey: "http-b"},
		{Name: "Legacy owner"},
		{Name: "Dirty owner", CheckerGeneration: 1, CheckerDirty: true, CheckerHTTPKey: "dirty-http"},
	}
	if err := db.Create(&workspaces).Error; err != nil {
		t.Fatal(err)
	}
	for i := range workspaces {
		EnsureWorkspaceConfigIDs(t, db, &workspaces[i])
	}
	for _, workspace := range workspaces {
		if err := db.Create(&domain.WorkspaceJudge{WorkspaceID: workspace.ID, JudgeID: 1}).Error; err != nil {
			t.Fatal(err)
		}
	}
	for id := uint64(1); id <= 14; id++ {
		if err := db.Create(&domain.Proxy{ID: id, IP: "192.0.2.1", Port: uint16(8000 + id), Country: "DE"}).Error; err != nil {
			t.Fatal(err)
		}
		if id == 14 {
			continue // Latest evidence without ownership must remain invisible.
		}
		for _, workspace := range workspaces {
			state := domain.ManagedProxyStateActive
			if id == 7 {
				state = domain.ManagedProxyStatePaused
			} else if id == 8 {
				state = domain.ManagedProxyStateArchived
			}
			if err := db.Create(&domain.ManagedProxy{WorkspaceID: workspace.ID, ProxyID: id, State: state}).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	a, b, dirty := workspaces[0], workspaces[1], workspaces[3]
	for _, plan := range []domain.ProxyCheckerPlan{
		{WorkspaceID: a.ID, ProxyID: 3, ProtocolID: 1, ConfigKey: "override-http"},
		{WorkspaceID: a.ID, ProxyID: 4, ProtocolID: 2, ConfigKey: "override-https", Transport: "quic"},
		{WorkspaceID: a.ID, ProxyID: 5, ProtocolID: 1, ConfigKey: ""},
		{WorkspaceID: a.ID, ProxyID: 6, ProtocolID: 5, ConfigKey: "future-key"},
		{WorkspaceID: a.ID, ProxyID: 11, ProtocolID: 4, ConfigKey: ""},
	} {
		plan.ConfigID = EnsureConfigID(t, db, plan.WorkspaceID, plan.ConfigKey)
		if err := db.Create(&plan).Error; err != nil {
			t.Fatal(err)
		}
	}
	checked := time.Date(2026, 10, 21, 12, 0, 0, 0, time.UTC)
	add := func(workspaceID uint, proxyID uint64, protocol int, key, transport string, alive bool, response uint16) {
		t.Helper()
		level := int(proxyID%3 + 1)
		row := domain.ProxyLatestStatistic{WorkspaceID: workspaceID, ProxyID: proxyID, ProtocolID: protocol,
			ConfigID: EnsureConfigID(t, db, workspaceID, key), ConfigKey: key, TransportProtocol: transport, Alive: alive, ResponseTime: response,
			CheckedAt: checked.Add(time.Duration(proxyID) * time.Second), StatisticID: proxyID*10 + uint64(protocol), JudgeID: 1, LevelID: &level}
		if proxyID == 6 {
			row.JudgeID = 2 // The assigned-judge predicate still belongs to its caller.
		}
		if err := db.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []uint64{1, 5, 7, 8, 14} {
		add(a.ID, id, 1, "http-a", "tcp", true, uint16(id*10))
	}
	add(a.ID, 1, 2, "https-a", "tcp", false, 1)
	add(a.ID, 1, 4, "socks5-a", "tcp", true, 1)
	add(a.ID, 2, 1, "obsolete", "tcp", true, 1)
	add(a.ID, 2, 1, "http-a", "tcp", false, 1)
	add(a.ID, 3, 1, "http-a", "tcp", false, 1)
	add(a.ID, 3, 1, "override-http", "tcp", true, 20)
	add(a.ID, 4, 2, "override-https", "quic", true, 20)
	add(a.ID, 6, 5, "future-key", "quic", true, 0)
	add(a.ID, 10, 1, "http-b", "tcp", true, 1)
	add(a.ID, 11, 4, "socks5-a", "tcp", true, 1)
	add(a.ID, 12, 4, "socks5-a", "quic", true, 1)
	add(a.ID, 13, 1, "", "tcp", true, 1)
	add(b.ID, 1, 1, "http-b", "tcp", false, 1)
	add(b.ID, 2, 1, "http-b", "tcp", true, 35)
	add(dirty.ID, 1, 1, "dirty-http", "tcp", true, 1)
	add(0, 9, 1, "legacy-key", "quic", true, 5)
	add(0, 10, 2, "", "tcp", true, 5)
	if err := db.Exec(`UPDATE proxy_latest_statistics SET response_time=NULL
WHERE workspace_id=? AND ((proxy_id=1 AND protocol_id=4) OR proxy_id=12)`, a.ID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&domain.ProxyReputation{ProxyID: 4, Kind: "overall", Score: 98, Label: "GOOD"}).Error; err != nil {
		t.Fatal(err)
	}
	return workspaces
}
