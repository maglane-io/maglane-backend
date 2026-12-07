package workspace

import (
	"encoding/json"
	"slices"
	"testing"

	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/judgestore"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm"
)

var testDefaultJudges = []judgestore.DefaultJudge{
	{URL: "https://judge-one.example.test/judge.php", Regex: "default"},
	{URL: "http://judge-two.example.test", Regex: "default"},
}

func useTestDefaultJudges(t *testing.T) {
	t.Helper()
	t.Chdir(t.TempDir())
	original := config.GetConfig()
	t.Cleanup(func() {
		if err := config.SetConfig(original); err != nil {
			t.Error(err)
		}
	})
	settings := original
	encoded, err := json.Marshal(testDefaultJudges)
	if err != nil {
		t.Fatal(err)
	}
	// The config's judge type is unexported; DefaultJudge has the same fields.
	if err := json.Unmarshal(encoded, &settings.Checker.Judges); err != nil {
		t.Fatal(err)
	}
	if err := config.SetConfig(settings); err != nil {
		t.Fatal(err)
	}
}

func workspaceJudgeList(t *testing.T, db *gorm.DB, workspaceID uint) []string {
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

func wantDefaultJudgeList() []string {
	want := make([]string, len(testDefaultJudges))
	for i, judge := range testDefaultJudges {
		want[i] = judge.URL + " " + judge.Regex
	}
	slices.Sort(want)
	return want
}

// New workspaces get the default judges in the transaction that creates them,
// so a judge list saved right after creation cannot be mixed with them.
func TestNewWorkspacesStartWithDefaultJudges(t *testing.T) {
	backends := []struct {
		name string
		open func(testing.TB) *gorm.DB
	}{{"sqlite", testdb.OpenSQLite}, {"postgres", testdb.OpenPostgres}}
	for _, backend := range backends {
		t.Run(backend.name, func(t *testing.T) {
			useTestDefaultJudges(t)
			db := backend.open(t)
			previous := pg.DB
			pg.DB = db
			t.Cleanup(func() { pg.DB = previous })

			user := domain.User{Email: "default-judges@example.test", Password: "hash", Role: "user"}
			if err := db.Create(&user).Error; err != nil {
				t.Fatal(err)
			}

			tx := db.Begin()
			if tx.Error != nil {
				t.Fatal(tx.Error)
			}
			personal, err := CreatePersonalWorkspaceForUser(tx, user)
			if err != nil {
				_ = tx.Rollback()
				t.Fatal(err)
			}
			if got := workspaceJudgeList(t, tx, personal.ID); !slices.Equal(got, wantDefaultJudgeList()) {
				_ = tx.Rollback()
				t.Fatalf("personal workspace judges inside the transaction = %v, want %v", got, wantDefaultJudgeList())
			}
			if err := tx.Rollback().Error; err != nil {
				t.Fatal(err)
			}
			if got := workspaceJudgeList(t, db, personal.ID); len(got) != 0 {
				t.Fatalf("judges after the caller's rollback = %v, want none", got)
			}

			shared, err := CreateWorkspace(user.ID, "Shared", nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := workspaceJudgeList(t, db, shared.ID); !slices.Equal(got, wantDefaultJudgeList()) {
				t.Fatalf("shared workspace judges = %v, want %v", got, wantDefaultJudgeList())
			}
			var judgeRows int64
			if err := db.Model(&domain.Judge{}).Count(&judgeRows).Error; err != nil {
				t.Fatal(err)
			}
			if judgeRows != int64(len(testDefaultJudges)) {
				t.Fatalf("stored %d judge rows, want %d", judgeRows, len(testDefaultJudges))
			}
		})
	}
}
