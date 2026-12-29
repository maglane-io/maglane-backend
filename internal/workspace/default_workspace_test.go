package workspace

import (
	"slices"
	"testing"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"

	"gorm.io/gorm"
)

// Removing a member must leave the workspace the user selected as their
// default, and only choose another one when the selected one is gone. Runs on
// SQLite and PostgreSQL, because the order of the memberships decides.
func TestRemovingAMembershipKeepsOneDefaultWorkspace(t *testing.T) {
	const oldest, middle, newest = 0, 1, 2
	for _, test := range []struct {
		name string
		// defaults are marked before the removal. Two of them are what
		// earlier versions left behind.
		defaults []int
		remove   int
		want     int
	}{
		{name: "another membership is removed", defaults: []int{middle}, remove: newest, want: middle},
		{name: "the oldest membership is removed", defaults: []int{newest}, remove: oldest, want: newest},
		{name: "the default is removed", defaults: []int{newest}, remove: newest, want: oldest},
		{name: "one of two defaults is removed", defaults: []int{oldest, newest}, remove: oldest, want: newest},
	} {
		for _, backend := range []struct {
			name string
			open func(testing.TB) *gorm.DB
		}{{"sqlite", testdb.OpenSQLite}, {"postgres", testdb.OpenPostgres}} {
			t.Run(test.name+"/"+backend.name, func(t *testing.T) {
				db := backend.open(t)
				member, workspaces := createMemberOfThreeWorkspaces(t, db)
				for _, index := range test.defaults {
					markDefaultWorkspace(t, db, member.ID, workspaces[index])
				}
				if err := RemoveWorkspaceMember(workspaces[test.remove], member.ID); err != nil {
					t.Fatal(err)
				}
				want := workspaces[test.want]
				if got := defaultWorkspaces(t, db, member.ID); !slices.Equal(got, []uint{want}) {
					t.Fatalf("default workspaces = %v, want only %d of %v", got, want, workspaces)
				}
				access, err := ResolveWorkspaceAccess(member.ID, 0)
				if err != nil || access.WorkspaceID != want {
					t.Fatalf("the user resolves to workspace %d (%v), want %d", access.WorkspaceID, err, want)
				}
			})
		}
	}
}

// Users who were left with two defaults resolve to the older one until they
// select a workspace again, which leaves only the selected one.
func TestSelectingAWorkspaceRepairsTwoDefaults(t *testing.T) {
	db := testdb.OpenSQLite(t)
	member, workspaces := createMemberOfThreeWorkspaces(t, db)
	markDefaultWorkspace(t, db, member.ID, workspaces[0])
	markDefaultWorkspace(t, db, member.ID, workspaces[1])
	if access, err := ResolveWorkspaceAccess(member.ID, 0); err != nil || access.WorkspaceID != workspaces[0] {
		t.Fatalf("two defaults resolve to %d (%v), want the older one %d", access.WorkspaceID, err, workspaces[0])
	}
	if err := SetDefaultWorkspace(member.ID, workspaces[1]); err != nil {
		t.Fatal(err)
	}
	if got := defaultWorkspaces(t, db, member.ID); !slices.Equal(got, workspaces[1:2]) {
		t.Fatalf("default workspaces = %v, want only the selected %d", got, workspaces[1])
	}
}

// createMemberOfThreeWorkspaces returns an operator of three workspaces of
// another user, in the order they were joined. None is their default yet.
func createMemberOfThreeWorkspaces(t *testing.T, db *gorm.DB) (domain.User, []uint) {
	t.Helper()
	original := pg.DB
	pg.DB = db
	t.Cleanup(func() { pg.DB = original })
	owner := domain.User{Email: "default-owner@example.test", Password: "hash", Role: "user"}
	member := domain.User{Email: "default-member@example.test", Password: "hash", Role: "user"}
	for _, user := range []*domain.User{&owner, &member} {
		if err := db.Create(user).Error; err != nil {
			t.Fatal(err)
		}
	}
	joined := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	ids := make([]uint, 0, 3)
	for index := range 3 {
		workspace := domain.Workspace{Name: "Shared"}
		if err := db.Create(&workspace).Error; err != nil {
			t.Fatal(err)
		}
		for _, membership := range []domain.WorkspaceMembership{
			{WorkspaceID: workspace.ID, UserID: owner.ID, Role: domain.WorkspaceRoleOwner},
			{WorkspaceID: workspace.ID, UserID: member.ID, Role: domain.WorkspaceRoleOperator, CreatedAt: joined.AddDate(0, index, 0)},
		} {
			if err := db.Create(&membership).Error; err != nil {
				t.Fatal(err)
			}
		}
		ids = append(ids, workspace.ID)
	}
	return member, ids
}

func markDefaultWorkspace(t *testing.T, db *gorm.DB, userID, workspaceID uint) {
	t.Helper()
	if err := db.Model(&domain.WorkspaceMembership{}).
		Where("user_id = ? AND workspace_id = ?", userID, workspaceID).
		Update("is_default", true).Error; err != nil {
		t.Fatal(err)
	}
}

func defaultWorkspaces(t *testing.T, db *gorm.DB, userID uint) []uint {
	t.Helper()
	var ids []uint
	if err := db.Model(&domain.WorkspaceMembership{}).
		Where("user_id = ? AND is_default = ?", userID, true).
		Order("workspace_id").Pluck("workspace_id", &ids).Error; err != nil {
		t.Fatal(err)
	}
	return ids
}
