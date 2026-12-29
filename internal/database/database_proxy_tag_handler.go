package database

import (
	"errors"
	"fmt"
	"slices"
	"sort"

	"maglane/internal/api/dto"
	"maglane/internal/checkerconfig"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrProxyTagNotFound     = errors.New("proxy tag not found")
	ErrProxyTagNameConflict = errors.New("proxy tag name already exists")
	ErrProxyAccessNotFound  = errors.New("proxy access not found")
)

func GetProxyTags(workspaceID uint) ([]dto.ProxyTag, error) {
	if pg.DB == nil {
		return nil, fmt.Errorf("database connection was not initialised")
	}

	var tags []domain.ProxyTag
	if err := pg.DB.
		Where("workspace_id = ?", workspaceID).
		Order("name_key ASC, id ASC").
		Find(&tags).Error; err != nil {
		return nil, err
	}

	return proxyTagsToDTO(tags), nil
}

func ValidateProxyTags(workspaceID uint, tagIDs []uint64) error {
	if pg.DB == nil {
		return fmt.Errorf("database connection was not initialised")
	}
	return RequireProxyTags(pg.DB, workspaceID, NormalizeUint64IDs(tagIDs))
}

func CreateProxyTag(workspaceID uint, name, color string) (dto.ProxyTag, error) {
	if pg.DB == nil {
		return dto.ProxyTag{}, fmt.Errorf("database connection was not initialised")
	}

	tag := domain.ProxyTag{WorkspaceID: workspaceID, Name: name, Color: color}
	if err := tag.Normalize(); err != nil {
		return dto.ProxyTag{}, err
	}

	var existing int64
	if err := pg.DB.Model(&domain.ProxyTag{}).
		Where("workspace_id = ? AND name_key = ?", workspaceID, tag.NameKey).
		Count(&existing).Error; err != nil {
		return dto.ProxyTag{}, err
	}
	if existing > 0 {
		return dto.ProxyTag{}, ErrProxyTagNameConflict
	}

	if err := pg.DB.Create(&tag).Error; err != nil {
		if pg.IsUniqueConstraintError(err) {
			return dto.ProxyTag{}, ErrProxyTagNameConflict
		}
		return dto.ProxyTag{}, err
	}

	return proxyTagToDTO(tag), nil
}

func UpdateProxyTag(workspaceID uint, tagID uint64, name, color string) (dto.ProxyTag, error) {
	if pg.DB == nil {
		return dto.ProxyTag{}, fmt.Errorf("database connection was not initialised")
	}
	if tagID == 0 {
		return dto.ProxyTag{}, ErrProxyTagNotFound
	}

	var updated domain.ProxyTag
	err := pg.DB.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("id = ? AND workspace_id = ?", tagID, workspaceID).First(&updated).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrProxyTagNotFound
			}
			return err
		}

		updated.Name = name
		updated.Color = color
		if err := updated.Normalize(); err != nil {
			return err
		}

		var conflict int64
		if err := tx.Model(&domain.ProxyTag{}).
			Where("workspace_id = ? AND name_key = ? AND id <> ?", workspaceID, updated.NameKey, tagID).
			Count(&conflict).Error; err != nil {
			return err
		}
		if conflict > 0 {
			return ErrProxyTagNameConflict
		}

		if err := tx.Save(&updated).Error; err != nil {
			if pg.IsUniqueConstraintError(err) {
				return ErrProxyTagNameConflict
			}
			return err
		}
		return nil
	})
	if err != nil {
		return dto.ProxyTag{}, err
	}

	return proxyTagToDTO(updated), nil
}

func DeleteProxyTag(workspaceID uint, tagID uint64) error {
	if pg.DB == nil {
		return fmt.Errorf("database connection was not initialised")
	}
	if tagID == 0 {
		return ErrProxyTagNotFound
	}

	checkerChanged := false
	err := pg.DB.Transaction(func(tx *gorm.DB) error {
		var locked domain.Workspace
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&locked, workspaceID).Error; err != nil {
			return err
		}
		for _, rule := range locked.DefaultCheckerSettings().Rules {
			if rule.TagID == tagID {
				locked.CheckerRevision++
				if err := recordCheckerRuleChanges(tx, workspaceID, locked.CheckerRevision, []uint64{tagID}); err != nil {
					return err
				}
				if err := tx.Model(&domain.Workspace{}).Where("id = ?", workspaceID).UpdateColumns(map[string]any{"checker_revision": locked.CheckerRevision, "checker_dirty": true}).Error; err != nil {
					return err
				}
				break
			}
		}
		result := tx.Where("id = ? AND workspace_id = ?", tagID, workspaceID).Delete(&domain.ProxyTag{})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return ErrProxyTagNotFound
		}
		var workspace domain.Workspace
		if err := tx.First(&workspace, workspaceID).Error; err != nil {
			return err
		}
		if workspace.CheckerConfig != nil {
			rules := make([]dto.TagCheckerRule, 0, len(workspace.CheckerConfig.Rules))
			for _, rule := range workspace.CheckerConfig.Rules {
				if rule.TagID != tagID {
					rules = append(rules, rule)
				}
			}
			if len(rules) == len(workspace.CheckerConfig.Rules) {
				return nil
			}
			workspace.CheckerConfig.Rules = rules
			workspace.CheckerDirty = true
			checkerChanged = true
			return tx.Model(&workspace).Select("CheckerConfig", "CheckerDirty").Updates(workspace).Error
		}
		return nil
	})
	if err == nil && checkerChanged {
		checkerconfig.Notify(workspaceID)
	}
	return err
}

func ReplaceProxyTags(workspaceID uint, proxyID uint64, tagIDs []uint64) ([]dto.ProxyTag, error) {
	if pg.DB == nil {
		return nil, fmt.Errorf("database connection was not initialised")
	}
	if proxyID == 0 {
		return nil, ErrProxyAccessNotFound
	}

	normalizedTagIDs := NormalizeUint64IDs(tagIDs)
	checkerChanged := false
	err := pg.DB.Transaction(func(tx *gorm.DB) error {
		if err := requireManagedProxies(tx, workspaceID, []uint64{proxyID}); err != nil {
			return err
		}
		if err := RequireProxyTags(tx, workspaceID, normalizedTagIDs); err != nil {
			return err
		}

		var oldTagIDs []uint64
		if err := tx.Model(&domain.ProxyTagAssignment{}).Where("workspace_id = ? AND proxy_id = ?", workspaceID, proxyID).Pluck("proxy_tag_id", &oldTagIDs).Error; err != nil {
			return err
		}
		if err := tx.Where("workspace_id = ? AND proxy_id = ?", workspaceID, proxyID).
			Delete(&domain.ProxyTagAssignment{}).Error; err != nil {
			return err
		}
		if err := createProxyTagAssignments(tx, workspaceID, []uint64{proxyID}, normalizedTagIDs); err != nil {
			return err
		}
		var err error
		checkerChanged, err = MarkCheckerAssignmentsDirty(tx, workspaceID, changedProxyTagIDs(oldTagIDs, normalizedTagIDs), []uint64{proxyID})
		return err
	})
	if err != nil {
		return nil, err
	}

	if checkerChanged {
		checkerconfig.TagAssignmentsChanged(workspaceID)
	}
	return GetProxyTagsForProxy(workspaceID, proxyID)
}

// AddProxyTagsToProxies adds import-selected tags without removing assignments
// already present on managed proxies that the workspace imported before.
func AddProxyTagsToProxies(workspaceID uint, proxyIDs, tagIDs []uint64) error {
	if pg.DB == nil {
		return fmt.Errorf("database connection was not initialised")
	}

	normalizedProxyIDs := NormalizeUint64IDs(proxyIDs)
	normalizedTagIDs := NormalizeUint64IDs(tagIDs)
	if len(normalizedProxyIDs) == 0 || len(normalizedTagIDs) == 0 {
		return nil
	}

	checkerChanged := false
	err := pg.DB.Transaction(func(tx *gorm.DB) error {
		if err := requireManagedProxies(tx, workspaceID, normalizedProxyIDs); err != nil {
			return err
		}
		if err := RequireProxyTags(tx, workspaceID, normalizedTagIDs); err != nil {
			return err
		}
		if err := createProxyTagAssignments(tx, workspaceID, normalizedProxyIDs, normalizedTagIDs); err != nil {
			return err
		}
		var err error
		checkerChanged, err = MarkCheckerAssignmentsDirty(tx, workspaceID, normalizedTagIDs, normalizedProxyIDs)
		return err
	})
	if err == nil {
		if checkerChanged {
			checkerconfig.TagAssignmentsChanged(workspaceID)
		}
	}
	return err
}

func AttachProxyTagsToInfos(workspaceID uint, proxies []dto.ProxyInfo) error {
	if len(proxies) == 0 {
		return nil
	}

	proxyIDs := make([]uint64, 0, len(proxies))
	for index := range proxies {
		proxies[index].Tags = []dto.ProxyTag{}
		if proxies[index].Id > 0 {
			proxyIDs = append(proxyIDs, uint64(proxies[index].Id))
		}
	}

	tagsByProxy, err := loadProxyTagsByProxyID(workspaceID, proxyIDs)
	if err != nil {
		return err
	}
	for index := range proxies {
		if tags, ok := tagsByProxy[uint64(proxies[index].Id)]; ok {
			proxies[index].Tags = tags
		}
	}
	return nil
}

func GetProxyTagsForProxy(workspaceID uint, proxyID uint64) ([]dto.ProxyTag, error) {
	tagsByProxy, err := loadProxyTagsByProxyID(workspaceID, []uint64{proxyID})
	if err != nil {
		return nil, err
	}
	if tags, ok := tagsByProxy[proxyID]; ok {
		return tags, nil
	}
	return []dto.ProxyTag{}, nil
}

func loadProxyTagsByProxyID(workspaceID uint, proxyIDs []uint64) (map[uint64][]dto.ProxyTag, error) {
	result := make(map[uint64][]dto.ProxyTag)
	proxyIDs = NormalizeUint64IDs(proxyIDs)
	if len(proxyIDs) == 0 {
		return result, nil
	}

	// A source search asks for the tags of every candidate route at once.
	for chunk := range slices.Chunk(proxyIDs, pg.DeleteChunkSize) {
		var rows []struct {
			ProxyID uint64 `gorm:"column:proxy_id"`
			ID      uint64 `gorm:"column:id"`
			Name    string `gorm:"column:name"`
			Color   string `gorm:"column:color"`
		}
		err := pg.DB.Table("proxy_tag_assignments pta").
			Select("pta.proxy_id, pt.id, pt.name, pt.color").
			Joins("JOIN proxy_tags pt ON pt.id = pta.proxy_tag_id AND pt.workspace_id = pta.workspace_id").
			Where("pta.workspace_id = ? AND pta.proxy_id IN ?", workspaceID, chunk).
			Order("pta.proxy_id ASC, pt.name_key ASC, pt.id ASC").
			Scan(&rows).Error
		if err != nil {
			return nil, err
		}

		for _, row := range rows {
			result[row.ProxyID] = append(result[row.ProxyID], dto.ProxyTag{
				ID: row.ID, Name: row.Name, Color: row.Color,
			})
		}
	}
	return result, nil
}

func requireManagedProxies(tx *gorm.DB, workspaceID uint, proxyIDs []uint64) error {
	if len(proxyIDs) == 0 {
		return nil
	}

	var count int64
	if err := tx.Model(&domain.ManagedProxy{}).
		Where("workspace_id = ? AND proxy_id IN ?", workspaceID, proxyIDs).
		Count(&count).Error; err != nil {
		return err
	}
	if count != int64(len(proxyIDs)) {
		return ErrProxyAccessNotFound
	}
	return nil
}

func RequireProxyTags(tx *gorm.DB, workspaceID uint, tagIDs []uint64) error {
	if len(tagIDs) == 0 {
		return nil
	}

	var count int64
	if err := tx.Model(&domain.ProxyTag{}).
		Where("workspace_id = ? AND id IN ?", workspaceID, tagIDs).
		Count(&count).Error; err != nil {
		return err
	}
	if count != int64(len(tagIDs)) {
		return ErrProxyTagNotFound
	}
	return nil
}

func createProxyTagAssignments(tx *gorm.DB, workspaceID uint, proxyIDs, tagIDs []uint64) error {
	if len(proxyIDs) == 0 || len(tagIDs) == 0 {
		return nil
	}

	assignments := make([]domain.ProxyTagAssignment, 0, len(proxyIDs)*len(tagIDs))
	for _, proxyID := range proxyIDs {
		for _, tagID := range tagIDs {
			assignments = append(assignments, domain.ProxyTagAssignment{
				WorkspaceID: workspaceID, ProxyID: proxyID, ProxyTagID: tagID,
			})
		}
	}

	return tx.Clauses(clause.OnConflict{DoNothing: true}).
		CreateInBatches(assignments, 500).Error
}

func NormalizeUint64IDs(values []uint64) []uint64 {
	if len(values) == 0 {
		return nil
	}

	seen := make(map[uint64]struct{}, len(values))
	normalized := make([]uint64, 0, len(values))
	for _, value := range values {
		if value == 0 {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		normalized = append(normalized, value)
	}
	sort.Slice(normalized, func(i, j int) bool { return normalized[i] < normalized[j] })
	return normalized
}

func proxyTagsToDTO(tags []domain.ProxyTag) []dto.ProxyTag {
	result := make([]dto.ProxyTag, 0, len(tags))
	for _, tag := range tags {
		result = append(result, proxyTagToDTO(tag))
	}
	return result
}

func proxyTagToDTO(tag domain.ProxyTag) dto.ProxyTag {
	return dto.ProxyTag{ID: tag.ID, Name: tag.Name, Color: tag.Color}
}

// Classification edits that retain the same checker tags need no refresh.
func changedProxyTagIDs(before, after []uint64) []uint64 {
	membership := make(map[uint64]bool, len(before)+len(after))
	for _, id := range before {
		membership[id] = true
	}
	for _, id := range after {
		membership[id] = !membership[id]
	}
	changed := make([]uint64, 0)
	for id, differs := range membership {
		if differs {
			changed = append(changed, id)
		}
	}
	return changed
}
