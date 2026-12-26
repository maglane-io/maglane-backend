// Package rotatortraffic records what happens to the requests that clients
// send through rotating proxies, and answers how much traffic each one carried
// and how much of it failed (ADR 0020).
//
// A listener asks the Recorder for an Attempt just before it selects an
// upstream route and gives it one outcome. The Recorder counts in memory; a
// request costs a map lookup and a short lock, and never a database call. Run
// writes the counters every 15 seconds, and once more on shutdown.
//
// The Store keeps 15-minute buckets for about two hours, hourly buckets for
// about a day and six-hour buckets for eight days. RunMaintenance merges and
// deletes them on one instance. Every request is in exactly one row, so a read
// sums the rows of its range whatever their bucket length.
//
// No target host, client address or upstream route is recorded.
//
// The package sits below the listeners. It never imports the core.
package rotatortraffic
