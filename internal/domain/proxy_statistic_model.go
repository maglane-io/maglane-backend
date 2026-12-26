package domain

import "time"

type ProxyStatistic struct {
	// Columns are ordered by PostgreSQL alignment (8B, 4B, 2B, 1B, varlena)
	// to avoid internal struct-like tuple padding on this high-volume table.
	ID        uint64    `gorm:"primaryKey;autoIncrement"`
	ProxyID   uint64    `gorm:"not null;index:idx_proxy_statistics_proxy_created_id,priority:1"`
	CreatedAt time.Time `gorm:"autoCreateTime;index:idx_proxy_statistics_proxy_created_id,sort:desc,priority:2"`

	JudgeID        uint   `gorm:"type:integer;not null"`
	ResponseTime   uint16 `gorm:"type:integer;not null"` // Milliseconds
	CheckTimeout   uint16 `gorm:"type:integer;not null;default:0"`
	ResponseBodyID *int32 `gorm:"column:response_body_id;type:integer" json:"-"`
	// EvidenceID stores the signed checker_configs.id (+alive / -dead) for
	// single-workspace checks so they avoid PostgreSQL array header overhead.
	// Multi-workspace checks leave EvidenceID NULL and populate EvidenceIDs.
	EvidenceID *int32 `gorm:"column:evidence_id;type:integer" json:"-"`

	ProtocolID   int   `gorm:"type:smallint"`
	LevelID      *int  `gorm:"type:smallint"`
	Attempt      uint8 `gorm:"type:smallint;not null"`
	CheckRetries uint8 `gorm:"type:smallint;not null;default:0"`

	Alive             bool       `gorm:"not null"`
	TransportProtocol string     `gorm:"size:8;not null;default:''"`
	EvidenceIDs       Int32Array `gorm:"column:evidence_ids" json:"-"`

	// Relationships
	Protocol Protocol       `gorm:"foreignKey:ProtocolID;constraint:OnUpdate:CASCADE,OnDelete:SET NULL;"`
	Level    AnonymityLevel `gorm:"foreignKey:LevelID;constraint:OnUpdate:CASCADE,OnDelete:SET NULL;"`
	Proxy    Proxy          `gorm:"foreignKey:ProxyID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;"`
	Judge    Judge          `gorm:"foreignKey:JudgeID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;"`

	// ResponseBody and CheckEvidence travel through the asynchronous stream
	// payload and are persisted via proxy_response_bodies and checker_configs.
	ResponseBody  string                   `gorm:"-"`
	CheckEvidence []WorkspaceCheckEvidence `gorm:"-" json:"CheckEvidence,omitempty"`

	// WorkspaceIDs travels with the asynchronous statistics payload so usage
	// can be attributed without querying ownership in the checker hot path.
	WorkspaceIDs []uint `gorm:"-" json:"WorkspaceIDs,omitempty"`

	// Stream identity is assigned by the consumer, never by the producer.
	EventStream string `gorm:"-" json:"-"`
	EventID     string `gorm:"-" json:"-"`
}

// ProxyStatisticEvent protects committed entries above the durable replay floor.
type ProxyStatisticEvent struct {
	Stream    string    `gorm:"primaryKey;size:255;index:idx_statistic_events_stream_sort,priority:1"`
	EventID   string    `gorm:"primaryKey;size:64"`
	SortID    string    `gorm:"size:41;not null;default:'';index:idx_statistic_events_stream_sort,priority:2"`
	CreatedAt time.Time `gorm:"autoCreateTime"`
}

// ProxyStatisticStream rejects historical replays after their individual
// identities have been retired. The floor is exclusive and never moves back.
type ProxyStatisticStream struct {
	Stream       string    `gorm:"primaryKey;size:255"`
	ReplayBefore string    `gorm:"size:41;not null;default:''"`
	UpdatedAt    time.Time `gorm:"autoUpdateTime"`
}

type WorkspaceCheckEvidence struct {
	WorkspaceID uint   `json:"workspace_id"`
	ConfigKey   string `json:"config_key"`
	Alive       bool   `json:"alive"`
}
type AnonymityLevel struct {
	ID   int    `gorm:"primaryKey;autoIncrement"`
	Name string `gorm:"size:50;not null;unique"` // elite, anonymous, transparent
}

type Protocol struct {
	ID   int    `gorm:"primaryKey;autoIncrement"`
	Name string `gorm:"size:6;not null;unique"` //http, https, socks4, socks5
}
