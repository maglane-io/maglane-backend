package domain

import "time"

// WorkspaceProxyFilterIndex is a denormalized read model for proxy list filtering.
type WorkspaceProxyFilterIndex struct {
	// Secondary workspace-scoped indexes are created by schema.EnsureReadModelSchema
	// and schema.EnsureProxyListPerformanceSchema. Keep only the primary key here so
	// AutoMigrate does not recreate retired global or duplicate indexes.
	WorkspaceID uint      `gorm:"column:workspace_id;primaryKey"`
	ProxyID     uint64    `gorm:"primaryKey"`
	LatestCheck time.Time `gorm:"not null;default:'0001-01-01 00:00:00+00'"`
	UpdatedAt   time.Time `gorm:"autoUpdateTime"`

	Port            uint16   `gorm:"type:integer;not null"`
	ResponseTime    uint16   `gorm:"type:integer;not null;default:0"`
	HealthOverall   *float32 `gorm:"type:real"`
	HealthHTTP      *float32 `gorm:"type:real"`
	HealthHTTPS     *float32 `gorm:"column:health_https;type:real"`
	HealthSOCKS4    *float32 `gorm:"type:real"`
	HealthSOCKS5    *float32 `gorm:"type:real"`
	ReputationScore *float32 `gorm:"type:real"`

	Attempt     uint8 `gorm:"type:smallint;not null;default:0"`
	Alive       bool  `gorm:"not null;default:false"`
	AliveHTTP   bool  `gorm:"not null;default:false"`
	AliveHTTPS  bool  `gorm:"column:alive_https;not null;default:false"`
	AliveSOCKS4 bool  `gorm:"not null;default:false"`
	AliveSOCKS5 bool  `gorm:"not null;default:false"`

	State           string  `gorm:"size:16;not null;default:'active'"`
	PauseReason     string  `gorm:"size:24;not null;default:''"`
	Host            string  `gorm:"column:host;type:varchar(253)"`
	IPAddress       *string `gorm:"column:ip_address;type:inet"`
	Country         string  `gorm:"size:56;not null;default:'N/A'"`
	EstimatedType   string  `gorm:"size:20;not null;default:'N/A'"`
	AnonymityLevel  string  `gorm:"size:50;not null;default:'N/A'"`
	ReputationLabel string  `gorm:"size:16;not null;default:'unknown'"`

	// Retired lowercase shadow columns and creation timestamp remain on the
	// Go struct for compatibility without consuming persisted table bytes.
	CountryKey   string    `gorm:"-"`
	TypeKey      string    `gorm:"-"`
	AnonymityKey string    `gorm:"-"`
	CreatedAt    time.Time `gorm:"-"`
}

func (WorkspaceProxyFilterIndex) TableName() string {
	return "user_proxy_filter_indexes"
}

// UserProxyFilterIndex is the compatibility name for workspace proxy filters.
//
// Deprecated: Use WorkspaceProxyFilterIndex.
type UserProxyFilterIndex = WorkspaceProxyFilterIndex
