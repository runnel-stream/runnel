package objstore_test

import (
	"testing"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/objstore/storetest"
)

func TestMem(t *testing.T) {
	storetest.Run(t, func(*testing.T) objstore.Store { return objstore.NewMem() })
}

// TestS3 runs the contract against the store named by
// RUNNEL_TEST_S3_ENDPOINT, each case on a fresh bucket; it skips without it.
func TestS3(t *testing.T) {
	storetest.Run(t, func(t *testing.T) objstore.Store { return objstore.NewTestS3(t) })
}
