package rotatingproxy

import (
	"context"
	"errors"
	"net"

	"maglane/internal/database"
	"maglane/internal/rotatortraffic"
)

// selectionOutcome is the traffic outcome of a failed route selection.
func selectionOutcome(err error) rotatortraffic.Outcome {
	if errors.Is(err, database.ErrRotatingProxyNoAliveProxies) {
		return rotatortraffic.NoProxy
	}
	return rotatortraffic.InternalFailed
}

// upstreamOutcome is the traffic outcome of a request its upstream route
// failed.
func upstreamOutcome(err error) rotatortraffic.Outcome {
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return rotatortraffic.TimedOut
	}
	return rotatortraffic.UpstreamFailed
}

// tunnelOutcome is the traffic outcome of a tunnel that was not opened. A
// stopping listener aborts its connects, which is no upstream failure.
func tunnelOutcome(connections *rotatorConnections, err error) rotatortraffic.Outcome {
	if connections != nil && connections.ctx.Err() != nil {
		return rotatortraffic.Cancelled
	}
	return upstreamOutcome(err)
}
