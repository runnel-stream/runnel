package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"
)

func TestLine(t *testing.T) {
	at := time.Unix(100, 0)
	require.Equal(t, "compat client=x at=100 serial=AB12N0000001 expires=220",
		line("x", at, `{"SessionToken": "fake.AB12N0000001.220"}`, nil))
	require.Equal(t, `compat client=x at=100 error="boom"`, line("x", at, "", errors.New("boom")))
	require.Contains(t, line("x", at, "ya29.real", nil), "error=")
}

// exec runs its command every --every until --for has passed, a line per
// run, and goes on after a failure.
func TestExecLoop(t *testing.T) {
	var out bytes.Buffer
	code := run(context.Background(), []string{"--name", "sh", "--every", "20ms", "--for", "70ms",
		"exec", "--", "sh", "-c", `echo fake.ABN1.123`}, &out, io.Discard)
	require.Equal(t, 0, code)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.GreaterOrEqual(t, len(lines), 3)
	for _, l := range lines {
		require.Regexp(t, `^compat client=sh at=\d+ serial=ABN1 expires=123$`, l)
	}

	out.Reset()
	code = run(context.Background(), []string{"--every", "10ms", "--for", "15ms", "exec", "--", "false"}, &out, io.Discard)
	require.Equal(t, 0, code)
	require.Contains(t, out.String(), "compat client=exec at=")
	require.Contains(t, out.String(), "error=")
	require.Equal(t, 2, strings.Count(out.String(), "\n"))
}

// go-aws: credentials whose Expires the SDK's cache moved 5 minutes early
// (into the past) still count, by the expiry their fake token encodes.
func TestAWSFetchIgnoresWindowedExpires(t *testing.T) {
	at := time.Now()
	exp := at.Add(2 * time.Minute)
	fetch := awsFetch(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{SessionToken: fmt.Sprintf("fake.SER1.%d", exp.Unix()),
			CanExpire: true, Expires: exp.Add(-5 * time.Minute)}, nil
	})
	text, err := fetch(context.Background())
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("compat client=go-aws at=%d serial=SER1 expires=%d", at.Unix(), exp.Unix()),
		line("go-aws", at, text, err))

	fetch = awsFetch(func(context.Context) (aws.Credentials, error) { return aws.Credentials{}, errors.New("no creds") })
	_, err = fetch(context.Background())
	require.EqualError(t, err, "no creds")
}
