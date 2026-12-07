package judgestore

import (
	"time"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
)

func GetWorkspacesThatDontHaveJudges() []domain.Workspace {
	var workspaces []domain.Workspace
	pg.DB.Where("id NOT IN (SELECT DISTINCT workspace_id FROM user_judges)").Find(&workspaces)
	return workspaces
}

func GetAllWorkspaceJudgeRelations() ([]domain.WorkspaceJudge, []domain.JudgeWithRegex) {
	var workspaceJudges []domain.WorkspaceJudge
	if err := pg.DB.Find(&workspaceJudges).Error; err != nil {
		return nil, nil
	}

	var results []struct {
		ID         uint   `gorm:"column:id"`
		FullString string `gorm:"column:full_string"`
		CreatedAt  time.Time
		Regex      string `gorm:"column:regex"`
	}

	if err := pg.DB.Table("user_judges").
		Select("judges.id, judges.full_string, judges.created_at, user_judges.regex").
		Joins("JOIN judges ON user_judges.judge_id = judges.id").
		Scan(&results).Error; err != nil {
		return nil, nil
	}

	var judgesWithRegex []domain.JudgeWithRegex
	for _, result := range results {
		judge := &domain.Judge{
			ID:         result.ID,
			FullString: result.FullString,
			CreatedAt:  result.CreatedAt,
		}
		judge.SetUp()
		judgesWithRegex = append(judgesWithRegex, domain.JudgeWithRegex{
			Judge: judge,
			Regex: result.Regex,
		})
	}

	return workspaceJudges, judgesWithRegex
}

func GetWorkspaceJudges(workspaceID uint) []dto.SimpleWorkspaceJudge {
	var results []dto.SimpleWorkspaceJudge

	if err := pg.DB.Table("user_judges").
		Select("judges.full_string AS Url, user_judges.regex AS Regex").
		Joins("JOIN judges ON user_judges.judge_id = judges.id").
		Where("user_judges.workspace_id = ?", workspaceID).
		Scan(&results).Error; err != nil {
		return nil
	}

	return results
}

func GetWorkspaceJudgesWithRegex(workspaceID uint) ([]domain.JudgeWithRegex, error) {
	return workspaceJudgesWithRegex(workspaceID, true)
}

// LoadWorkspaceJudges returns a workspace's judges like
// GetWorkspaceJudgesWithRegex but without DNS lookups. Judge.GetIp falls back
// to the hostname until the judge routine resolves the address.
func LoadWorkspaceJudges(workspaceID uint) ([]domain.JudgeWithRegex, error) {
	return workspaceJudgesWithRegex(workspaceID, false)
}

func workspaceJudgesWithRegex(workspaceID uint, resolveIPs bool) ([]domain.JudgeWithRegex, error) {
	var rows []struct {
		ID         uint      `gorm:"column:id"`
		FullString string    `gorm:"column:full_string"`
		CreatedAt  time.Time `gorm:"column:created_at"`
		Regex      string    `gorm:"column:regex"`
	}

	if err := pg.DB.Table("user_judges").
		Select("judges.id, judges.full_string, judges.created_at, user_judges.regex").
		Joins("JOIN judges ON user_judges.judge_id = judges.id").
		Where("user_judges.workspace_id = ?", workspaceID).
		Scan(&rows).Error; err != nil {
		return nil, err
	}

	result := make([]domain.JudgeWithRegex, 0, len(rows))
	for _, row := range rows {
		judge := &domain.Judge{
			ID:         row.ID,
			FullString: row.FullString,
			CreatedAt:  row.CreatedAt,
		}
		judge.SetUp()
		if resolveIPs {
			judge.UpdateIp()
		}
		result = append(result, domain.JudgeWithRegex{
			Judge: judge,
			Regex: row.Regex,
		})
	}

	return result, nil
}
