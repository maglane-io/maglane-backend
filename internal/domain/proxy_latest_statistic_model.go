package domain

import "time"

type ProxyLatestStatistic struct {
	// Primary key order is (workspace_id, config_id, proxy_id, protocol_id);
	// non-key columns are packed beside key columns to eliminate alignment gaps.
	WorkspaceID       uint      `gorm:"primaryKey;not null;default:0;index:idx_latest_proxy_workspace_protocol,priority:2"`
	ConfigID          int32     `gorm:"primaryKey;type:integer;not null;default:0"`
	JudgeID           uint      `gorm:"type:integer"`
	ProxyID           uint64    `gorm:"primaryKey;index:idx_latest_proxy_workspace_protocol,priority:1"`
	StatisticID       uint64    `gorm:"not null;index:idx_proxy_latest_statistics_statistic_id"`
	CheckedAt         time.Time `gorm:"not null"`
	ResponseTime      uint16    `gorm:"type:integer"`
	ProtocolID        int       `gorm:"primaryKey;type:smallint;index:idx_latest_proxy_workspace_protocol,priority:3"`
	LevelID           *int      `gorm:"type:smallint"`
	Attempt           uint8     `gorm:"type:smallint"`
	Alive             bool      `gorm:"not null"`
	TransportProtocol string    `gorm:"size:8;not null;default:''"`

	// ConfigKey is hydrated from checker_configs when needed; persisted as ConfigID.
	ConfigKey string `gorm:"-"`

	// Relationships
	Proxy    Proxy    `gorm:"foreignKey:ProxyID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;"`
	Protocol Protocol `gorm:"foreignKey:ProtocolID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;"`

	CreatedAt time.Time `gorm:"-"`
	UpdatedAt time.Time `gorm:"-"`
}
