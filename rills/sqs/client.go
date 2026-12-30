package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials/endpointcreds"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// place is where a queue is.
type place struct {
	region     string
	fips, dual bool // which of the region's endpoints
	host       string
	name       string
	fifo       bool
}

var (
	// regionRE is one label of a host name, and none that another service
	// has a host for under the same domain: with the region s3,
	// sqs.s3.amazonaws.com would be somebody's bucket.
	regionRE = regexp.MustCompile(`^([a-z]{2}|eusc)(-[a-z]+){1,2}-[0-9]{1,2}$`)
	pathRE   = regexp.MustCompile(`^/[0-9]{12}/([^/]+)$`)
)

// placeOfURL is the place of the queue with the URL s. The host must be the
// one the SDK itself has for SQS in the region.
func placeOfURL(s string) (place, error) {
	const want = "want https://sqs.<region>.amazonaws.com/<account>/<name>"
	u, err := url.Parse(s)
	if err != nil {
		return place{}, errors.New("config: queueUrl is not a URL: " + want)
	}
	path := pathRE.FindStringSubmatch(u.EscapedPath())
	if u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || path == nil || !queueRE.MatchString(path[1]) {
		return place{}, errors.New("config: queueUrl is not the URL of a queue: " + want)
	}
	labels := strings.Split(u.Host, ".")
	if len(labels) > 2 && regionRE.MatchString(labels[1]) {
		for _, p := range []place{{}, {fips: true}, {dual: true}, {fips: true, dual: true}} {
			p.region = labels[1]
			if p.setHost() == nil && p.host == u.Host {
				p.setName(path[1])
				return p, nil
			}
		}
	}
	return place{}, fmt.Errorf("config: queueUrl: %q is not a host of Amazon SQS: %s", u.Host, want)
}

func placeOfName(name, region string) (place, error) {
	if !regionRE.MatchString(region) {
		return place{}, fmt.Errorf("config: region %q is not an AWS region, such as eu-west-1", region)
	}
	p := place{region: region}
	p.setName(name)
	return p, p.setHost()
}

func (p *place) setName(name string) { p.name, p.fifo = name, strings.HasSuffix(name, ".fifo") }

func (p *place) setHost() error {
	e, err := sqs.NewDefaultEndpointResolverV2().ResolveEndpoint(context.Background(),
		sqs.EndpointParameters{Region: &p.region, UseFIPS: &p.fips, UseDualStack: &p.dual})
	if err != nil {
		return fmt.Errorf("config: no endpoint of SQS for the region %s: %w", p.region, err)
	}
	p.host = e.URI.Host
	return nil
}

// environ is all this rill takes of the variables the AWS SDKs read.
type environ struct {
	region    string
	credsURL  string // the shim's, which serves the node's credential
	credsAuth string
}

// takeEnv reads what it takes of the AWS variables and unsets all of them.
// The author of a Pipeline sets a node's environment. The client is not made
// with the SDK's package config, which would take from there, and from the
// files it names, another endpoint (AWS_ENDPOINT_URL), other authorities
// (AWS_CA_BUNDLE), a program to run for credentials (AWS_CONFIG_FILE) and
// the role of the machine; unsetting them is for what the rest of the SDK
// reads by itself, now or in a later version.
func takeEnv() (environ, error) {
	e := environ{region: os.Getenv("AWS_REGION"), credsURL: os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI")}
	if e.region == "" {
		e.region = os.Getenv("AWS_DEFAULT_REGION")
	}
	e.credsAuth = os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN")
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); strings.HasPrefix(name, "AWS_") {
			if err := os.Unsetenv(name); err != nil {
				return environ{}, err
			}
		}
	}
	return e, nil
}

// provider gives the node's aws credential, from the endpoint the shim
// serves in the pod and from nowhere else.
func (e environ) provider(maxBackoff time.Duration) (aws.CredentialsProvider, error) {
	u, err := url.Parse(e.credsURL)
	if e.credsURL == "" || err != nil || u.Scheme != "http" || u.User != nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		// Another address would be the machine's or the cluster's identity.
		return nil, errors.New("no AWS credentials: give the node an aws credential")
	}
	p := endpointcreds.New(e.credsURL, func(o *endpointcreds.Options) {
		o.AuthorizationToken = e.credsAuth
		o.HTTPClient = httpClient(u.Scheme, u.Host)
		o.Retryer = retryer(maxBackoff)
	})
	return aws.NewCredentialsCache(p, func(o *aws.CredentialsCacheOptions) { o.ExpiryWindow = 5 * time.Minute }), nil
}

func retryer(maxBackoff time.Duration) aws.Retryer {
	return retry.NewStandard(func(o *retry.StandardOptions) { o.MaxAttempts, o.MaxBackoff = 5, maxBackoff })
}

// newClient is a client of SQS in the queue's region. A request names its
// queue in its body: all go to the region's endpoint, whatever the queue's
// URL is.
func newClient(c *config, env environ, o options) (*sqs.Client, error) {
	opts := sqs.Options{Region: c.at.region, Credentials: o.credentials, Retryer: retryer(o.maxBackoff)}
	scheme, host := "https", c.at.host
	if o.endpoint != "" {
		u, err := url.Parse(o.endpoint)
		if err != nil {
			return nil, err
		}
		opts.BaseEndpoint, scheme, host = &o.endpoint, u.Scheme, u.Host
	}
	if c.at.fips {
		opts.EndpointOptions.UseFIPSEndpoint = aws.FIPSEndpointStateEnabled
	}
	if c.at.dual {
		opts.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateEnabled
	}
	if opts.Credentials == nil {
		var err error
		if opts.Credentials, err = env.provider(o.maxBackoff); err != nil {
			return nil, err
		}
	}
	opts.HTTPClient = httpClient(scheme, host)
	return sqs.New(opts), nil
}

// httpClient sends requests to one server only, itself: not through a
// proxy, which the environment would name, and not on to where a redirect
// points, since it could take the signed request there.
func httpClient(scheme, host string) *http.Client {
	return &http.Client{
		Timeout: 2 * time.Minute, // of a try, a long poll or 1 MiB included
		Transport: &pinned{scheme: scheme, host: host, next: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			TLSHandshakeTimeout:   30 * time.Second,
			ResponseHeaderTimeout: time.Minute,
			IdleConnTimeout:       90 * time.Second,
			ForceAttemptHTTP2:     true,
		}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// pinned refuses a request to any other server than host.
type pinned struct {
	scheme, host string
	next         http.RoundTripper
}

func (p *pinned) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != p.scheme || r.URL.Host != p.host {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, fmt.Errorf("a request to %s was not sent: it is not %s", r.URL.Host, p.host)
	}
	return p.next.RoundTrip(r)
}
