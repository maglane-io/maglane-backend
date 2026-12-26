package domain

// Only protocols changed by matching checker rules need a materialized override.
// Workspaces hold default keys, avoiding rows for every untagged proxy route.
type ProxyCheckerPlan struct {
	WorkspaceID uint   `gorm:"primaryKey"`
	ProxyID     uint64 `gorm:"primaryKey"`
	ProtocolID  int    `gorm:"primaryKey;type:smallint"`
	ConfigID    int32  `gorm:"type:integer;not null;default:0"`
	Transport   string `gorm:"not null;size:8"`
	ConfigKey   string `gorm:"-"`
}
