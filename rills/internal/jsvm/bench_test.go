package jsvm

import (
	"context"
	"testing"
	"time"
)

// router and js pay this for every row.
func BenchmarkBounded(b *testing.B) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	vm := New(ctx)
	defer vm.Close()
	f := func() error { return nil }
	b.ReportAllocs()
	for b.Loop() {
		if err := vm.Bounded(time.Second, f); err != nil {
			b.Fatal(err)
		}
	}
}
