// Command credcompat is a client of the credential compatibility matrix
// (test/kind/credentials_test.go): it fetches a node's credentials every
// --every for --for through one client's default credential chain and
// prints, for each fetch, one line on stdout (the node's output stream):
//
//	compat client=<name> at=<unix seconds> serial=<serial> expires=<unix seconds>
//	compat client=<name> at=<unix seconds> error=<quoted message>
//
// at is when the fetch started. The broker of the matrix is the test
// build's (broker.FakeMinters): its aws session tokens and gcp access
// tokens read fake.<serial>.<expiry>, which is where serial and expires
// come from. A failed fetch is printed and the loop goes on.
//
// Clients:
//
//	go-aws   AWS SDK for Go v2: config.LoadDefaultConfig once, then
//	         Credentials.Retrieve every time
//	go-gcp   golang.org/x/oauth2/google: FindDefaultCredentials once, then
//	         TokenSource.Token every time
//	exec     runs the command after -- every time and reads the token in
//	         its stdout (aws configure export-credentials, gcloud auth
//	         print-access-token)
//
// The Python clients (boto3, google-auth) are compat.py, which prints the
// same lines.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"golang.org/x/oauth2/google"
)

// fakeToken is the token form of the test broker: fake.<serial>.<expiry>.
var fakeToken = regexp.MustCompile(`fake\.([A-Za-z0-9]+)\.([0-9]+)`)

// cloudPlatform is the scope the gcp clients ask for.
const cloudPlatform = "https://www.googleapis.com/auth/cloud-platform"

// fetchTimeout bounds one fetch.
const fetchTimeout = 60 * time.Second

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("credcompat", flag.ContinueOnError)
	fs.SetOutput(stderr)
	name := fs.String("name", "", "the client's name in the lines printed (default: the client)")
	every := fs.Duration("every", 20*time.Second, "time between the starts of two fetches")
	total := fs.Duration("for", 8*time.Minute, "how long to go on fetching")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() < 1 {
		fmt.Fprintln(stderr, "credcompat: name a client: go-aws, go-gcp or exec -- <command>")
		return 2
	}
	client := fs.Arg(0)
	if *name == "" {
		*name = client
	}
	fetch, err := newFetcher(ctx, client, fs.Args()[1:], stderr)
	if err != nil {
		fmt.Fprintf(stderr, "credcompat: %v\n", err)
		return 2
	}
	end := time.Now().Add(*total)
	for {
		start := time.Now()
		fctx, cancel := context.WithTimeout(ctx, fetchTimeout)
		tok, err := fetch(fctx)
		cancel()
		fmt.Fprintln(stdout, line(*name, start, tok, err))
		next := start.Add(*every)
		if !next.Before(end) {
			return 0
		}
		select {
		case <-ctx.Done():
			return 0
		case <-time.After(time.Until(next)):
		}
	}
}

// line is the output line of one fetch that returned text holding a
// token, or err.
func line(name string, at time.Time, text string, err error) string {
	head := fmt.Sprintf("compat client=%s at=%d", name, at.Unix())
	if err == nil {
		m := fakeToken.FindStringSubmatch(text)
		if m == nil {
			err = errors.New("no fake.<serial>.<expiry> token in what the client returned")
		} else {
			return fmt.Sprintf("%s serial=%s expires=%s", head, m[1], m[2])
		}
	}
	return head + " error=" + strconv.Quote(err.Error())
}

// awsFetch is the go-aws fetch: the session token retrieve returns. It
// does not judge expiry by the SDK's Credentials.Expires: LoadDefaultConfig
// wraps the container provider in aws.CredentialsCache, whose 5-minute
// ExpiryWindow is subtracted from Expires, so with the matrix's short-lived
// fake tokens Expires is always in the past though the token is not.
// Expiry is judged, as for every client, from the expiry the fake token
// encodes (printed by line, checked by the matrix's ParseCompat).
func awsFetch(retrieve func(context.Context) (aws.Credentials, error)) func(context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		c, err := retrieve(ctx)
		if err != nil {
			return "", err
		}
		return c.SessionToken, nil
	}
}

// newFetcher is the fetch of client: it returns text that holds the token.
func newFetcher(ctx context.Context, client string, rest []string, stderr io.Writer) (func(context.Context) (string, error), error) {
	switch client {
	case "go-aws":
		cfg, err := config.LoadDefaultConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("aws config: %w", err)
		}
		return awsFetch(cfg.Credentials.Retrieve), nil
	case "go-gcp":
		creds, err := google.FindDefaultCredentials(ctx, cloudPlatform)
		if err != nil {
			return nil, fmt.Errorf("google default credentials: %w", err)
		}
		return func(context.Context) (string, error) {
			t, err := creds.TokenSource.Token()
			if err != nil {
				return "", err
			}
			if !t.Expiry.IsZero() && !t.Expiry.After(time.Now()) {
				return "", fmt.Errorf("the library returned a token that expired at %s", t.Expiry.UTC().Format(time.RFC3339))
			}
			return t.AccessToken, nil
		}, nil
	case "exec":
		if len(rest) > 0 && rest[0] == "--" {
			rest = rest[1:]
		}
		if len(rest) == 0 {
			return nil, errors.New("exec: no command after --")
		}
		return func(ctx context.Context) (string, error) {
			var out, errOut bytes.Buffer
			cmd := exec.CommandContext(ctx, rest[0], rest[1:]...)
			cmd.Stdout = &out
			cmd.Stderr = io.MultiWriter(&errOut, stderr)
			if err := cmd.Run(); err != nil {
				msg := bytes.TrimSpace(errOut.Bytes())
				if len(msg) > 300 {
					msg = msg[len(msg)-300:]
				}
				return "", fmt.Errorf("%s: %w: %s", rest[0], err, msg)
			}
			return out.String(), nil
		}, nil
	}
	return nil, fmt.Errorf("unknown client %q", client)
}
