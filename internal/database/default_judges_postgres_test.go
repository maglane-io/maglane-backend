package database

import (
	"context"
	"slices"
	"testing"
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/judgestore"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// These tests check that default judges never end up next to a judge list
// that a settings save stores at the same time. Both sides take the workspace
// row lock; the attach looks for judges only after it holds the lock.

var raceDefaultJudges = []judgestore.DefaultJudge{
	{URL: "https://judge-one.example.test/judge.php", Regex: "default"},
	{URL: "http://judge-two.example.test", Regex: "default"},
}

const raceCustomJudge = "http://demo-target.example.test/judge"

func customJudgeSettings() dto.UserSettings {
	return dto.UserSettings{
		SimpleUserJudges: []dto.SimpleWorkspaceJudge{{Url: raceCustomJudge, Regex: "maglane-demo"}},
		ProvidedFields:   map[string]bool{"judges": true},
	}
}

func createJudgeRaceWorkspace(t *testing.T, db *gorm.DB) (domain.Workspace, domain.User) {
	t.Helper()
	user := domain.User{Email: "judge-race@example.test", Password: "hash", Role: "user"}
	if err := db.Create(&user).Error; err != nil {
		t.Fatal(err)
	}
	workspace := domain.Workspace{Name: "Judge race"}
	if err := db.Create(&workspace).Error; err != nil {
		t.Fatal(err)
	}
	return workspace, user
}

// storedJudges lists the workspace's judges as "url regex", sorted.
func storedJudges(t *testing.T, db *gorm.DB, workspaceID uint) []string {
	t.Helper()
	var rows []struct {
		FullString string
		Regex      string
	}
	if err := db.Table("user_judges").
		Select("judges.full_string, user_judges.regex").
		Joins("JOIN judges ON judges.id = user_judges.judge_id").
		Where("user_judges.workspace_id = ?", workspaceID).
		Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	judges := make([]string, len(rows))
	for i, row := range rows {
		judges[i] = row.FullString + " " + row.Regex
	}
	slices.Sort(judges)
	return judges
}

func backendPID(t *testing.T, tx *gorm.DB) int {
	t.Helper()
	var pid int
	if err := tx.Raw("SELECT pg_backend_pid()").Scan(&pid).Error; err != nil {
		t.Fatal(err)
	}
	return pid
}

// waitUntilBlockedBy waits until another session waits for a lock held by the
// session with the given backend pid.
func waitUntilBlockedBy(t *testing.T, db *gorm.DB, pid int, done <-chan error) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("the second transaction finished without waiting for the lock: %v", err)
		default:
		}
		var waiting int64
		if err := db.Raw("SELECT count(*) FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid))", pid).Scan(&waiting).Error; err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the second transaction never waited for the workspace lock")
}

func waitForResult(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the second transaction did not finish after the lock was released")
	}
}

func TestDefaultJudgesSkipJudgesSavedBeforeAttachPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	workspace, user := createJudgeRaceWorkspace(t, db)

	if err := UpdateWorkspaceSettings(workspace.ID, user.ID, customJudgeSettings()); err != nil {
		t.Fatal(err)
	}
	attached, err := judgestore.AttachDefaultJudgesToWorkspace(workspace.ID, raceDefaultJudges)
	if err != nil {
		t.Fatal(err)
	}
	if attached {
		t.Fatal("defaults were attached to a workspace that already had judges")
	}
	if got, want := storedJudges(t, db, workspace.ID), []string{raceCustomJudge + " maglane-demo"}; !slices.Equal(got, want) {
		t.Fatalf("judges = %v, want %v", got, want)
	}
}

func TestSettingsSaveReplacesDefaultsAttachedWhileItWaitedPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	workspace, user := createJudgeRaceWorkspace(t, db)

	attach := db.Begin()
	if attach.Error != nil {
		t.Fatal(attach.Error)
	}
	t.Cleanup(func() { _ = attach.Rollback() })
	attached, err := judgestore.AttachDefaultJudgesIfNone(attach, workspace.ID, raceDefaultJudges)
	if err != nil {
		t.Fatal(err)
	}
	if !attached {
		t.Fatal("defaults were not attached to a workspace without judges")
	}

	saved := make(chan error, 1)
	go func() { saved <- UpdateWorkspaceSettings(workspace.ID, user.ID, customJudgeSettings()) }()
	waitUntilBlockedBy(t, db, backendPID(t, attach), saved)

	if err := attach.Commit().Error; err != nil {
		t.Fatal(err)
	}
	waitForResult(t, saved)
	if got, want := storedJudges(t, db, workspace.ID), []string{raceCustomJudge + " maglane-demo"}; !slices.Equal(got, want) {
		t.Fatalf("judges = %v, want only the saved judge %v", got, want)
	}
}

func TestDefaultJudgesSkipJudgesSavedWhileAttachWaitedPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	workspace, _ := createJudgeRaceWorkspace(t, db)

	// Hold the workspace lock the way a settings save does, store a judge, and
	// let the attach queue behind it.
	save := db.Begin()
	if save.Error != nil {
		t.Fatal(save.Error)
	}
	t.Cleanup(func() { _ = save.Rollback() })
	var locked domain.Workspace
	if err := save.Clauses(clause.Locking{Strength: "UPDATE"}).First(&locked, workspace.ID).Error; err != nil {
		t.Fatal(err)
	}
	custom := domain.Judge{FullString: raceCustomJudge}
	if err := save.Create(&custom).Error; err != nil {
		t.Fatal(err)
	}
	if err := save.Create(&domain.WorkspaceJudge{WorkspaceID: workspace.ID, JudgeID: custom.ID, Regex: "maglane-demo"}).Error; err != nil {
		t.Fatal(err)
	}

	type result struct {
		attached bool
		err      error
	}
	results := make(chan result, 1)
	done := make(chan error, 1)
	go func() {
		attached, err := judgestore.AttachDefaultJudgesToWorkspace(workspace.ID, raceDefaultJudges)
		results <- result{attached, err}
		done <- err
	}()
	waitUntilBlockedBy(t, db, backendPID(t, save), done)

	if err := save.Commit().Error; err != nil {
		t.Fatal(err)
	}
	waitForResult(t, done)
	if outcome := <-results; outcome.attached {
		t.Fatal("defaults were attached although a judge was saved while the attach waited")
	}
	if got, want := storedJudges(t, db, workspace.ID), []string{raceCustomJudge + " maglane-demo"}; !slices.Equal(got, want) {
		t.Fatalf("judges = %v, want %v", got, want)
	}
}

func TestEnsureJudgesIsIdempotentPostgres(t *testing.T) {
	db := setupProxyIngestionPostgresTest(t)
	urls := judgestore.DefaultJudgeURLs(raceDefaultJudges)
	first, err := judgestore.EnsureJudges(db, append(urls, urls[0], ""))
	if err != nil {
		t.Fatal(err)
	}
	second, err := judgestore.EnsureJudges(db.WithContext(context.Background()), urls)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != len(urls) || len(second) != len(urls) {
		t.Fatalf("ids = %v then %v, want one per URL %v", first, second, urls)
	}
	for _, url := range urls {
		if first[url] == 0 || first[url] != second[url] {
			t.Fatalf("judge %s: id %d then %d", url, first[url], second[url])
		}
	}
	var count int64
	if err := db.Model(&domain.Judge{}).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != int64(len(urls)) {
		t.Fatalf("stored %d judges, want %d", count, len(urls))
	}
}
