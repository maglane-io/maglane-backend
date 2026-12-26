package rotatortraffic

import (
	"cmp"
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/charmbracelet/log"

	"maglane/internal/domain"
)

const (
	flushInterval = 15 * time.Second
	flushTimeout  = 10 * time.Second
	// finalFlushTimeout bounds the write that runs while the process stops.
	finalFlushTimeout = 5 * time.Second
	flushBatchSize    = 500
	// maxCounters bounds the memory of a process that cannot reach its
	// database or serves an extreme number of rotating proxies.
	maxCounters = 50_000
	// writeWindow is how long after its bucket ended a counter may still be
	// written. It must stay below mergeDelay: a counter written after its
	// bucket was merged would be counted twice.
	writeWindow     = 45 * time.Minute
	warningInterval = time.Minute
)

// Kind says how a client used a rotating proxy.
type Kind int16

const (
	HTTP   = Kind(domain.RotatorTrafficHTTP)
	Tunnel = Kind(domain.RotatorTrafficTunnel)
)

// Outcome is what became of one request.
type Outcome uint8

const (
	// Succeeded: response headers arrived, or the tunnel was opened. What the
	// target answered does not matter.
	Succeeded Outcome = iota
	// NoProxy: no route in the pool qualified.
	NoProxy
	// UpstreamFailed: the upstream route refused or broke the connection.
	UpstreamFailed
	// TimedOut: the upstream route did not answer in time.
	TimedOut
	// InternalFailed: Maglane could not process the request.
	InternalFailed
	// Cancelled: the client left or the listener stopped first.
	Cancelled
)

type counterKey struct {
	rotatorID uint64
	bucket    int64 // unix seconds of the bucket's start
	kind      Kind
}

// counter holds one bucket of one rotating proxy in memory. Its row always
// receives the full counts, so a repeated write changes nothing.
type counter struct {
	workspaceID uint
	segment     int64

	mu      sync.Mutex
	version uint64
	counts  domain.RotatorTrafficCounts
	// stored is the newest version known to be committed. Only a flush
	// reads or writes it.
	stored uint64
}

// Recorder counts requests in memory and writes them in the background. A nil
// Recorder records nothing.
type Recorder struct {
	store *Store
	now   func() time.Time
	limit int

	// mu guards the map. A change to a counter holds it for reading, so an
	// eviction cannot come between finding a counter and changing it.
	mu       sync.RWMutex
	counters map[counterKey]*counter

	flushMu     sync.Mutex
	refused     atomic.Int64
	lost        atomic.Int64
	lastWarning time.Time
}

// NewRecorder returns a Recorder that writes to store. Run must run for the
// counts to be stored.
func NewRecorder(store *Store) *Recorder {
	return &Recorder{store: store, now: time.Now, limit: maxCounters, counters: make(map[counterKey]*counter)}
}

// Attempt is one request on its way to an outcome. It belongs to the
// goroutine that serves the request.
type Attempt struct {
	recorder    *Recorder
	workspaceID uint
	rotatorID   uint64
	kind        Kind
	started     time.Time
	done        bool
}

// Begin starts an attempt. Its latency counts from here.
func (r *Recorder) Begin(workspaceID uint, rotatorID uint64, kind Kind) *Attempt {
	return &Attempt{recorder: r, workspaceID: workspaceID, rotatorID: rotatorID, kind: kind, started: time.Now()}
}

// Finish records the attempt's outcome. The first call decides; later ones
// change nothing.
func (a *Attempt) Finish(outcome Outcome) { a.finish(outcome, 0) }

// Answered records that response headers with status arrived.
func (a *Attempt) Answered(status int) { a.finish(Succeeded, status) }

// Discard ends the attempt without recording it. It is for requests the
// client itself broke, such as an oversized or unreadable body.
func (a *Attempt) Discard() { a.done = true }

func (a *Attempt) finish(outcome Outcome, status int) {
	if a.done {
		return
	}
	a.done = true
	elapsed := time.Since(a.started)
	a.recorder.change(a.workspaceID, a.rotatorID, a.kind, func(c *domain.RotatorTrafficCounts) {
		switch outcome {
		case Succeeded:
			c.Succeeded++
			switch {
			case status >= 500:
				c.HTTP5xx++
			case status >= 400:
				c.HTTP4xx++
			}
			*latencyBand(c, elapsed)++
		case NoProxy:
			c.NoProxy++
		case UpstreamFailed:
			c.UpstreamFailed++
		case TimedOut:
			c.TimedOut++
		case Cancelled:
			c.Cancelled++
		default:
			c.InternalFailed++
		}
	})
}

// AddBytes records transferred bytes in the bucket in which a transfer ends.
func (r *Recorder) AddBytes(workspaceID uint, rotatorID uint64, kind Kind, bytes uint64) {
	if bytes == 0 {
		return
	}
	r.change(workspaceID, rotatorID, kind, func(c *domain.RotatorTrafficCounts) { c.Bytes += int64(bytes) })
}

func latencyBand(c *domain.RotatorTrafficCounts, elapsed time.Duration) *int64 {
	switch {
	case elapsed <= 100*time.Millisecond:
		return &c.Le100
	case elapsed <= 250*time.Millisecond:
		return &c.Le250
	case elapsed <= 500*time.Millisecond:
		return &c.Le500
	case elapsed <= time.Second:
		return &c.Le1000
	case elapsed <= 2500*time.Millisecond:
		return &c.Le2500
	case elapsed <= 5*time.Second:
		return &c.Le5000
	case elapsed <= 10*time.Second:
		return &c.Le10000
	default:
		return &c.Gt10000
	}
}

func (r *Recorder) change(workspaceID uint, rotatorID uint64, kind Kind, apply func(*domain.RotatorTrafficCounts)) {
	if r == nil || workspaceID == 0 || rotatorID == 0 {
		return
	}
	key := counterKey{rotatorID: rotatorID, bucket: r.now().UTC().Truncate(fineBucket).Unix(), kind: kind}
	r.mu.RLock()
	if c := r.counters[key]; c != nil {
		c.change(apply)
		r.mu.RUnlock()
		return
	}
	r.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	c := r.counters[key]
	if c == nil {
		if len(r.counters) >= r.limit {
			r.refused.Add(1)
			return
		}
		// Segment 0 is reserved for merged rows.
		c = &counter{workspaceID: workspaceID, segment: rand.Int64N(1<<63-1) + 1}
		r.counters[key] = c
	}
	c.change(apply)
}

func (c *counter) change(apply func(*domain.RotatorTrafficCounts)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	apply(&c.counts)
	c.version++
}

// Run writes the counters until ctx ends, then once more. It must stop after
// the listeners, so that the last write includes their last requests.
func (r *Recorder) Run(ctx context.Context) {
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalFlushTimeout)
			defer cancel()
			if err := r.Flush(flushCtx); err != nil {
				log.Warn("rotator traffic: final write failed; the last counts are lost", "error", err)
			}
			return
		case <-ticker.C:
			flushCtx, cancel := context.WithTimeout(ctx, flushTimeout)
			err := r.Flush(flushCtx)
			cancel()
			if errors.Is(err, context.Canceled) {
				err = nil
			}
			r.warn(err)
		}
	}
}

// warn reports failed writes and dropped counts at most once a minute.
func (r *Recorder) warn(err error) {
	if now := time.Now(); now.Sub(r.lastWarning) >= warningInterval {
		refused, lost := r.refused.Swap(0), r.lost.Swap(0)
		if err == nil && refused == 0 && lost == 0 {
			return
		}
		log.Warn("rotator traffic: some counts were not stored", "error", err, "refused_events", refused, "expired_counters", lost)
		r.lastWarning = now
	}
}

type pendingCounter struct {
	key     counterKey
	counter *counter
	row     domain.RotatorTraffic
}

// Flush writes every counter that changed since its last committed write.
func (r *Recorder) Flush(ctx context.Context) error {
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	expired := r.now().Add(-writeWindow - fineBucket).Unix()
	pending := make([]pendingCounter, 0)
	r.mu.RLock()
	for key, c := range r.counters {
		if key.bucket < expired {
			continue
		}
		c.mu.Lock()
		version, counts := c.version, c.counts
		c.mu.Unlock()
		if version == c.stored {
			continue
		}
		pending = append(pending, pendingCounter{key: key, counter: c, row: domain.RotatorTraffic{
			RotatorID: key.rotatorID, BucketStart: time.Unix(key.bucket, 0).UTC(), Segment: c.segment,
			WorkspaceID: c.workspaceID, Version: version, RotatorTrafficCounts: counts,
			BucketMinutes: minutes(fineBucket), Kind: int16(key.kind),
		}})
	}
	r.mu.RUnlock()

	slices.SortFunc(pending, func(a, b pendingCounter) int {
		return cmp.Or(cmp.Compare(a.key.rotatorID, b.key.rotatorID), cmp.Compare(a.key.bucket, b.key.bucket), cmp.Compare(a.key.kind, b.key.kind))
	})
	var err error
	for batch := range slices.Chunk(pending, flushBatchSize) {
		rows := make([]domain.RotatorTraffic, len(batch))
		for i := range batch {
			rows[i] = batch[i].row
		}
		if err = r.store.Write(ctx, rows); err != nil {
			break
		}
		for i := range batch {
			batch[i].counter.stored = batch[i].row.Version
		}
	}
	r.evict(expired)
	return err
}

// evict drops the counters that no request can change any more: those that
// are stored, and those that are too old to be written.
func (r *Recorder) evict(expired int64) {
	finished := r.now().Add(-2 * fineBucket).Unix()
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, c := range r.counters {
		switch {
		case key.bucket <= finished && c.version == c.stored:
			delete(r.counters, key)
		case key.bucket < expired:
			delete(r.counters, key)
			r.lost.Add(1)
		}
	}
}
