package database

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	testdb "maglane/internal/testkit/db"
	workspaces "maglane/internal/workspace"

	"gorm.io/gorm"
)

// Two owners leave at the same moment, one through each operation. Exactly one
// may succeed. Both writes wait for each other for a short time, so without the
// workspace lock both transactions count two owners before either one commits.
func TestConcurrentOwnerChangesKeepOneOwnerPostgres(t *testing.T) {
	demote := func(workspaceID, userID uint) error {
		return workspaces.UpdateWorkspaceMember(workspaceID, userID, domain.WorkspaceRoleAdmin, false)
	}
	remove := workspaces.RemoveWorkspaceMember
	deleteAccount := func(_, userID uint) error {
		_, err := DeleteUserAccountWithResult(context.Background(), userID)
		return err
	}

	for _, test := range []struct {
		name          string
		first, second func(workspaceID, userID uint) error
	}{
		{"demote and demote", demote, demote},
		{"remove and remove", remove, remove},
		{"demote and remove", demote, remove},
		{"demote and delete account", demote, deleteAccount},
		{"remove and delete account", remove, deleteAccount},
		{"delete account and delete account", deleteAccount, deleteAccount},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := testdb.OpenPostgres(t)
			original := pg.DB
			pg.DB = db
			t.Cleanup(func() { pg.DB = original })

			owners := []domain.User{
				{Email: "first@example.test", Password: "hash", Role: "user"},
				{Email: "second@example.test", Password: "hash", Role: "user"},
			}
			if err := db.Create(&owners).Error; err != nil {
				t.Fatal(err)
			}
			for _, owner := range owners {
				testdb.CreateWorkspaceForUser(t, db, owner)
			}
			shared := domain.Workspace{ID: 100, Name: "Shared"}
			if err := db.Create(&shared).Error; err != nil {
				t.Fatal(err)
			}
			for _, owner := range owners {
				if err := db.Create(&domain.WorkspaceMembership{WorkspaceID: shared.ID, UserID: owner.ID, Role: domain.WorkspaceRoleOwner}).Error; err != nil {
					t.Fatal(err)
				}
			}

			waitForBothMembershipWrites(t, db)
			results := make(chan error, 2)
			go func() { results <- test.first(shared.ID, owners[0].ID) }()
			go func() { results <- test.second(shared.ID, owners[1].ID) }()

			succeeded := 0
			for range 2 {
				switch err := <-results; {
				case err == nil:
					succeeded++
				case errors.Is(err, workspaces.ErrWorkspaceLastOwner), errors.Is(err, ErrWorkspaceOwnershipTransferRequired):
				default:
					t.Errorf("unexpected error: %v", err)
				}
			}
			var remaining int64
			if err := db.Model(&domain.WorkspaceMembership{}).Where("workspace_id = ? AND role = ?", shared.ID, domain.WorkspaceRoleOwner).Count(&remaining).Error; err != nil {
				t.Fatal(err)
			}
			if succeeded != 1 || remaining != 1 {
				t.Fatalf("succeeded=%d remaining owners=%d, want 1 and 1", succeeded, remaining)
			}
		})
	}
}

// waitForBothMembershipWrites holds the first membership write until a second
// transaction is ready to write too, or 300 ms have passed.
func waitForBothMembershipWrites(t *testing.T, db *gorm.DB) {
	t.Helper()
	var mu sync.Mutex
	arrived := 0
	both := make(chan struct{})
	wait := func(tx *gorm.DB) {
		if tx.Statement.Table != "workspace_memberships" {
			return
		}
		mu.Lock()
		arrived++
		if arrived == 2 {
			close(both)
		}
		mu.Unlock()
		select {
		case <-both:
		case <-time.After(300 * time.Millisecond):
		}
	}
	if err := db.Callback().Update().Before("gorm:update").Register("test:both_writes", wait); err != nil {
		t.Fatal(err)
	}
	if err := db.Callback().Delete().Before("gorm:delete").Register("test:both_writes", wait); err != nil {
		t.Fatal(err)
	}
}
