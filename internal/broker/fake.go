//go:build brokerfake

package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"runnel.stream/runnel/api/v1alpha1"
)

// This file is built only with the tag brokerfake, for the credential
// compatibility matrix on kind (test/kind/credentials_test.go): a broker
// built so mints made-up credentials that expire soon, so that the clients
// meet several expiries within minutes. No production image carries it.

// fakeProject and fakeServiceAccount stand in for what a real gcp source
// tells.
const (
	fakeProject        = "runnel-fake"
	fakeServiceAccount = "fake@" + fakeProject + ".iam.gserviceaccount.com"
)

// FakeMinters mint, for every source type, credentials that expire ttl
// after now(): aws keys whose session token, and gcp access tokens that,
// read fake.<serial>.<expiry in Unix seconds>; the access key id carries
// the serial too. A serial is never handed out twice, by this process or
// another (each process draws a random prefix). Static values are minted
// as without the fake.
func FakeMinters(ttl time.Duration, now func() time.Time) map[string]Minter {
	var b [4]byte
	_, _ = rand.Read(b[:])
	f := &shortFake{ttl: ttl, now: now, prefix: strings.ToUpper(hex.EncodeToString(b[:]))}
	return map[string]Minter{
		sourceGCPKey:         f,
		sourceGCPImpersonate: f,
		sourceAWSKeys:        f,
		sourceAWSAssumeRole:  f,
		sourceStatic:         staticMinter{},
	}
}

type shortFake struct {
	ttl    time.Duration
	now    func() time.Time
	prefix string // 8 upper-case hex digits
	n      atomic.Uint64
}

func (f *shortFake) Mint(_ context.Context, cred *v1alpha1.Credential, _ map[string][]byte, req MintRequest) (*Minted, error) {
	n := f.n.Add(1)
	serial := fmt.Sprintf("%sN%07d", f.prefix, n%10_000_000)
	expiry := f.now().Add(f.ttl)
	token := "fake." + serial + "." + strconv.FormatInt(expiry.Unix(), 10)
	switch req.Kind {
	case kindAWS:
		return &Minted{
			// ASIA, the prefix of temporary keys, then 16 characters.
			AccessKeyID:     "ASIA" + f.prefix + fmt.Sprintf("%08d", n%100_000_000),
			SecretAccessKey: "fake-secret-" + serial,
			SessionToken:    token,
			Expiry:          expiry,
		}, nil
	case kindGCP:
		sa := cred.Spec.Source.ServiceAccount
		if sa == "" {
			sa = fakeServiceAccount
		}
		return &Minted{Token: token, ServiceAccountEmail: sa, ProjectID: fakeProject, Expiry: expiry}, nil
	}
	return nil, permanent("the fake mints only aws and gcp", nil)
}
