package main

import (
	"context"
	"time"

	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/objstore"
)

// defaultHistoryCompactInterval is the default of --history-compact-interval.
const defaultHistoryCompactInterval = time.Hour

// compactLoop compacts the closed hours of history (history.CompactClosed)
// at once, then every interval, until ctx ends. Before each pass, until
// one succeeds, it indexes the run records written before the history
// index existed (history.Backfill: once per store, nothing once done). A
// failed pass is logged; the next one starts afresh from the store.
// settle is history.CompactClosedSettle's (history.CompactSettle but in
// tests).
func compactLoop(ctx context.Context, store objstore.Store, prefix string, interval, settle time.Duration, logf func(string, ...any)) {
	t := time.NewTimer(0)
	defer t.Stop()
	backfilled := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !backfilled {
			err := history.Backfill(ctx, store, prefix)
			backfilled = err == nil
			if err != nil && ctx.Err() == nil {
				logf("history index backfill: %v; tried again at the next pass", err)
			}
		}
		if err := history.CompactClosedSettle(ctx, store, prefix, settle); err != nil && ctx.Err() == nil {
			logf("history compaction: %v; the next pass starts afresh from the store", err)
		}
		t.Reset(interval)
	}
}

// runCompactor runs compactLoop: with --kube only while this replica
// holds the Lease names.HistoryCompactorLease (b.elect), without it in
// every replica (one coordinator in local and dev setups). interval 0
// never compacts.
func runCompactor(ctx context.Context, b backends, store objstore.Store, prefix string, interval, settle time.Duration, logf func(string, ...any)) {
	if interval == 0 {
		return
	}
	loop := func(ctx context.Context) { compactLoop(ctx, store, prefix, interval, settle, logf) }
	if b.elect == nil {
		loop(ctx)
		return
	}
	if err := b.elect(ctx, loop); err != nil {
		logf("history compaction: %v", err)
	}
}
