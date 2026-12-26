package broker

import (
	"context"

	"runnel.stream/runnel/api/v1alpha1"
)

// staticMinter mints static: every key of the Secret, as it is, with no
// expiry (static values do not expire, and are the one long-lived
// material a pod may hold).
type staticMinter struct{}

func (staticMinter) Mint(_ context.Context, _ *v1alpha1.Credential, secret map[string][]byte, _ MintRequest) (*Minted, error) {
	if len(secret) == 0 {
		return nil, permanent("the Secret holds no values", nil)
	}
	values := make(map[string]string, len(secret))
	for k, v := range secret {
		values[k] = string(v)
	}
	return &Minted{Values: values}, nil
}
