//go:build brokerfake

package main

import (
	"flag"
	"fmt"
	"time"

	"runnel.stream/runnel/internal/broker"
)

// A build with the tag brokerfake (the image target broker-fake, for the
// credential compatibility matrix on kind) takes --fake-ttl: the broker
// then mints made-up credentials that expire after it (broker.FakeMinters).
func init() {
	testFlags = func(fs *flag.FlagSet) (func() map[string]broker.Minter, func() error) {
		ttl := fs.Duration("fake-ttl", 0,
			"TEST BUILD ONLY: mint fake aws and gcp credentials that expire after this long; 0 mints from the real sources")
		minters := func() map[string]broker.Minter {
			if *ttl <= 0 {
				return nil
			}
			return broker.FakeMinters(*ttl, time.Now)
		}
		check := func() error {
			if *ttl < 0 {
				return fmt.Errorf("--fake-ttl %v is negative", *ttl)
			}
			return nil
		}
		return minters, check
	}
}
