package judgestore

import (
	"net/url"
	"sort"
	"strings"

	"maglane/internal/config"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// DefaultJudge is one configured default judge.
type DefaultJudge struct {
	URL   string
	Regex string
}

// ConfiguredDefaultJudges returns the configured default judges with their URLs
// normalized as Judge.SetUp stores them. Blocked websites and repeated URLs are
// skipped. It does no network lookups.
func ConfiguredDefaultJudges() []DefaultJudge {
	configured := config.GetConfig().Checker.Judges
	entries := make([]DefaultJudge, len(configured))
	for i, judge := range configured {
		entries[i] = DefaultJudge{URL: judge.URL, Regex: judge.Regex}
	}
	return normalizeDefaultJudges(entries, config.IsWebsiteBlocked)
}

func normalizeDefaultJudges(entries []DefaultJudge, blocked func(string) bool) []DefaultJudge {
	defaults := make([]DefaultJudge, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, judge := range entries {
		raw := strings.TrimSpace(judge.URL)
		if raw == "" {
			continue
		}
		if blocked(raw) {
			log.Info("Skipping default judge because website is blocked", "url", raw)
			continue
		}
		parsed, err := url.Parse(raw)
		if err != nil {
			log.Warn("Skipping invalid default judge", "url", raw, "error", err)
			continue
		}
		normalized := parsed.String()
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		defaults = append(defaults, DefaultJudge{URL: normalized, Regex: judge.Regex})
	}
	return defaults
}

// EnsureJudges stores a judge row for every URL that has none yet and returns
// the judge IDs by URL. It only runs database statements.
func EnsureJudges(tx *gorm.DB, urls []string) (map[string]uint, error) {
	unique := make([]string, 0, len(urls))
	seen := make(map[string]struct{}, len(urls))
	for _, raw := range urls {
		if _, exists := seen[raw]; exists || raw == "" {
			continue
		}
		seen[raw] = struct{}{}
		unique = append(unique, raw)
	}
	ids := make(map[string]uint, len(unique))
	if len(unique) == 0 {
		return ids, nil
	}
	// A fixed insert order keeps concurrent callers from locking the same new
	// rows in opposite orders.
	sort.Strings(unique)
	rows := make([]domain.Judge, len(unique))
	for i, raw := range unique {
		rows[i] = domain.Judge{FullString: raw}
	}
	if err := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "full_string"}},
		DoNothing: true,
	}).Create(&rows).Error; err != nil {
		return nil, err
	}
	var stored []domain.Judge
	if err := tx.Select("id", "full_string").Where("full_string IN ?", unique).Find(&stored).Error; err != nil {
		return nil, err
	}
	for _, judge := range stored {
		ids[judge.FullString] = judge.ID
	}
	return ids, nil
}

// AttachDefaultJudgesIfNone gives a workspace the default judges when it has no
// judges, inside tx. It first takes the workspace row lock that settings saves
// take, and only then looks for judges in a separate statement. A judge list
// saved concurrently therefore always wins over the defaults: either it is
// committed before the check and the defaults are skipped, or it waits for the
// lock and replaces the defaults afterwards. It reports whether the defaults
// were attached.
func AttachDefaultJudgesIfNone(tx *gorm.DB, workspaceID uint, defaults []DefaultJudge) (bool, error) {
	if len(defaults) == 0 {
		return false, nil
	}
	var locked domain.Workspace
	if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Select("id").First(&locked, workspaceID).Error; err != nil {
		return false, err
	}
	var existing int64
	if err := tx.Model(&domain.WorkspaceJudge{}).Where("workspace_id = ?", workspaceID).Count(&existing).Error; err != nil {
		return false, err
	}
	if existing > 0 {
		return false, nil
	}
	ids, err := EnsureJudges(tx, DefaultJudgeURLs(defaults))
	if err != nil {
		return false, err
	}
	relations := make([]domain.WorkspaceJudge, 0, len(defaults))
	for _, judge := range defaults {
		id, ok := ids[judge.URL]
		if !ok {
			continue
		}
		relations = append(relations, domain.WorkspaceJudge{WorkspaceID: workspaceID, JudgeID: id, Regex: judge.Regex})
	}
	if len(relations) == 0 {
		return false, nil
	}
	if err := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "workspace_id"}, {Name: "judge_id"}},
		DoNothing: true,
	}).Create(&relations).Error; err != nil {
		return false, err
	}
	return true, nil
}

// AttachDefaultJudgesToWorkspaces gives each listed workspace the defaults if
// it still has no judges, one transaction per workspace, and returns the
// workspaces that got them. The judge rows are stored first, so the
// per-workspace transactions normally only add relations.
func AttachDefaultJudgesToWorkspaces(workspaceIDs []uint, defaults []DefaultJudge) []uint {
	if len(workspaceIDs) == 0 || len(defaults) == 0 {
		return nil
	}
	if _, err := EnsureJudges(pg.DB, DefaultJudgeURLs(defaults)); err != nil {
		log.Error("Error storing default judges", "error", err)
		return nil
	}
	attached := make([]uint, 0, len(workspaceIDs))
	for _, workspaceID := range workspaceIDs {
		ok, err := AttachDefaultJudgesToWorkspace(workspaceID, defaults)
		if err != nil {
			log.Error("Error adding default judges to workspace", "workspace_id", workspaceID, "error", err)
			continue
		}
		if ok {
			attached = append(attached, workspaceID)
		}
	}
	return attached
}

// AttachDefaultJudgesToWorkspace runs AttachDefaultJudgesIfNone in its own
// transaction.
func AttachDefaultJudgesToWorkspace(workspaceID uint, defaults []DefaultJudge) (bool, error) {
	attached := false
	err := pg.DB.Transaction(func(tx *gorm.DB) error {
		var err error
		attached, err = AttachDefaultJudgesIfNone(tx, workspaceID, defaults)
		return err
	})
	return attached, err
}

// DefaultJudgeURLs lists the URLs of defaults.
func DefaultJudgeURLs(defaults []DefaultJudge) []string {
	urls := make([]string, len(defaults))
	for i, judge := range defaults {
		urls[i] = judge.URL
	}
	return urls
}
