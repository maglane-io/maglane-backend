package domain

import "time"

// Kinds of rotator traffic.
const (
	RotatorTrafficHTTP   int16 = 0
	RotatorTrafficTunnel int16 = 1
)

// RotatorTraffic counts what happened to the requests one rotating proxy
// received during one time bucket. internal/rotatortraffic writes, merges and
// reads the rows.
//
// The wide columns come first so that rows carry no alignment padding.
type RotatorTraffic struct {
	RotatorID   uint64    `gorm:"primaryKey;autoIncrement:false"`
	BucketStart time.Time `gorm:"primaryKey;index:idx_rotator_traffic_workspace,priority:2;index:idx_rotator_traffic_bucket,priority:2"`
	// Segment names the in-memory counter that wrote the row, so that a
	// counter recreated for the same bucket never overwrites an earlier one.
	// Merged rows have segment 0.
	Segment     int64 `gorm:"primaryKey;autoIncrement:false"`
	WorkspaceID uint  `gorm:"not null;index:idx_rotator_traffic_workspace,priority:1"`
	// Version orders the writes of one segment: a late write of an older
	// state is ignored.
	Version uint64 `gorm:"not null"`

	RotatorTrafficCounts

	// BucketMinutes is the length of the bucket: 15, 60 or 360.
	BucketMinutes int16 `gorm:"primaryKey;autoIncrement:false;index:idx_rotator_traffic_bucket,priority:1"`
	Kind          int16 `gorm:"primaryKey;autoIncrement:false"`
}

func (RotatorTraffic) TableName() string { return "rotator_traffic" }

// RotatorTrafficCounts are the counters of one bucket. Every request has
// exactly one outcome: Succeeded, NoProxy, UpstreamFailed, TimedOut,
// InternalFailed or Cancelled. HTTP4xx and HTTP5xx are parts of Succeeded,
// and the latency bands split Succeeded.
type RotatorTrafficCounts struct {
	Bytes int64 `gorm:"not null" json:"bytes"`

	Succeeded      int64 `gorm:"type:integer;not null" json:"succeeded"`
	HTTP4xx        int64 `gorm:"column:http_4xx;type:integer;not null" json:"http4xx"`
	HTTP5xx        int64 `gorm:"column:http_5xx;type:integer;not null" json:"http5xx"`
	NoProxy        int64 `gorm:"type:integer;not null" json:"noProxy"`
	UpstreamFailed int64 `gorm:"type:integer;not null" json:"upstreamFailed"`
	TimedOut       int64 `gorm:"type:integer;not null" json:"timedOut"`
	InternalFailed int64 `gorm:"type:integer;not null" json:"internalFailed"`
	Cancelled      int64 `gorm:"type:integer;not null" json:"cancelled"`

	// Milliseconds to the response headers or the opened tunnel.
	Le100   int64 `gorm:"column:le_100;type:integer;not null" json:"le100"`
	Le250   int64 `gorm:"column:le_250;type:integer;not null" json:"le250"`
	Le500   int64 `gorm:"column:le_500;type:integer;not null" json:"le500"`
	Le1000  int64 `gorm:"column:le_1000;type:integer;not null" json:"le1000"`
	Le2500  int64 `gorm:"column:le_2500;type:integer;not null" json:"le2500"`
	Le5000  int64 `gorm:"column:le_5000;type:integer;not null" json:"le5000"`
	Le10000 int64 `gorm:"column:le_10000;type:integer;not null" json:"le10000"`
	Gt10000 int64 `gorm:"column:gt_10000;type:integer;not null" json:"gt10000"`
}

// Failed is the number of requests that got neither an answer nor a tunnel.
// Requests the client gave up on are not failures.
func (c RotatorTrafficCounts) Failed() int64 {
	return c.NoProxy + c.UpstreamFailed + c.TimedOut + c.InternalFailed
}

// Add adds other to c.
func (c *RotatorTrafficCounts) Add(other RotatorTrafficCounts) {
	c.Bytes += other.Bytes
	c.Succeeded += other.Succeeded
	c.HTTP4xx += other.HTTP4xx
	c.HTTP5xx += other.HTTP5xx
	c.NoProxy += other.NoProxy
	c.UpstreamFailed += other.UpstreamFailed
	c.TimedOut += other.TimedOut
	c.InternalFailed += other.InternalFailed
	c.Cancelled += other.Cancelled
	c.Le100 += other.Le100
	c.Le250 += other.Le250
	c.Le500 += other.Le500
	c.Le1000 += other.Le1000
	c.Le2500 += other.Le2500
	c.Le5000 += other.Le5000
	c.Le10000 += other.Le10000
	c.Gt10000 += other.Gt10000
}
