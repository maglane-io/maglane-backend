package database

import (
	"context"
	"testing"
	"time"

	"maglane/internal/domain"
	testdb "maglane/internal/testkit/db"
)

func TestDeleteOldProxySnapshots_DeletesOnlyRowsOlderThanCutoff(t *testing.T) {
	db := setupRotatingProxyTestDB(t)
	if err := db.AutoMigrate(&domain.ProxySnapshot{}); err != nil {
		t.Fatalf("auto migrate proxy snapshots: %v", err)
	}

	user := domain.User{
		Email:    "snapshot-retention@example.com",
		Password: "password123",
	}
	if err := db.Create(&user).Error; err != nil {
		t.Fatalf("create user: %v", err)
	}
	testdb.CreateWorkspaceForUser(t, db, user)

	now := time.Now().UTC()
	oldSnapshot := domain.ProxySnapshot{
		WorkspaceID: user.ID,
		Metric:      domain.ProxySnapshotMetricAlive,
		Count:       12,
		CreatedAt:   now.Add(-40 * 24 * time.Hour),
	}
	recentSnapshot := domain.ProxySnapshot{
		WorkspaceID: user.ID,
		Metric:      domain.ProxySnapshotMetricAlive,
		Count:       18,
		CreatedAt:   now.Add(-2 * 24 * time.Hour),
	}
	if err := db.Create(&oldSnapshot).Error; err != nil {
		t.Fatalf("create old snapshot: %v", err)
	}
	if err := db.Create(&recentSnapshot).Error; err != nil {
		t.Fatalf("create recent snapshot: %v", err)
	}

	deleted, err := DeleteOldProxySnapshots(context.Background(), now.Add(-30*24*time.Hour), 10)
	if err != nil {
		t.Fatalf("delete old snapshots: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted snapshots = %d, want 1", deleted)
	}

	assertRetentionRow(t, db, &domain.ProxySnapshot{}, oldSnapshot.ID, false)
	assertRetentionRow(t, db, &domain.ProxySnapshot{}, recentSnapshot.ID, true)
}

func TestDeleteOldProxyHistory_DeletesOnlyRowsOlderThanCutoff(t *testing.T) {
	db := setupRotatingProxyTestDB(t)
	if err := db.AutoMigrate(&domain.ProxyHistory{}); err != nil {
		t.Fatalf("auto migrate proxy histories: %v", err)
	}

	user := domain.User{
		Email:    "history-retention@example.com",
		Password: "password123",
	}
	if err := db.Create(&user).Error; err != nil {
		t.Fatalf("create user: %v", err)
	}
	testdb.CreateWorkspaceForUser(t, db, user)

	now := time.Now().UTC()
	oldHistory := domain.ProxyHistory{
		WorkspaceID: user.ID,
		ProxyCount:  100,
		CreatedAt:   now.Add(-120 * 24 * time.Hour),
	}
	recentHistory := domain.ProxyHistory{
		WorkspaceID: user.ID,
		ProxyCount:  110,
		CreatedAt:   now.Add(-5 * 24 * time.Hour),
	}
	if err := db.Create(&oldHistory).Error; err != nil {
		t.Fatalf("create old history: %v", err)
	}
	if err := db.Create(&recentHistory).Error; err != nil {
		t.Fatalf("create recent history: %v", err)
	}

	deleted, err := DeleteOldProxyHistory(context.Background(), now.Add(-60*24*time.Hour), 10)
	if err != nil {
		t.Fatalf("delete old histories: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted histories = %d, want 1", deleted)
	}

	assertRetentionRow(t, db, &domain.ProxyHistory{}, oldHistory.ID, false)
	assertRetentionRow(t, db, &domain.ProxyHistory{}, recentHistory.ID, true)
}
