// Package s3x holds what the S3 rills share: the client, the way an object
// is named in messages, and errors put in words that are safe to log.
package s3x

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"unicode"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/ec2rolecreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"runnel.stream/runnel/rills/internal/rill"
)

// endpointEnv is the SDK's own variable for another S3 endpoint. The SDK
// reads it itself; the tests set it to reach s3fake.
const endpointEnv = "AWS_ENDPOINT_URL_S3"

// testEndpoint is the server the package's own tests send a node with the
// shim's credential to: its environment cannot name one.
var testEndpoint string

// Option changes the client New makes.
type Option func(*options)

type options struct {
	noInstanceRole bool
	agent          string
}

// WithAgent names the program in the User-Agent of every request, as app/ and
// the name.
func WithAgent(name string) Option { return func(o *options) { o.agent = name } }

// WithoutInstanceRole keeps the client from acting as the machine it runs
// on, the last resort of the SDK's chain: its metadata server is never
// asked. New fails when no other source of credentials is configured.
func WithoutInstanceRole() Option { return func(o *options) { o.noInstanceRole = true } }

// imdsDisabled is ClientDisabled of the SDK's package imds, which only its
// config package needs otherwise (TestWithoutInstanceRole watches it).
const imdsDisabled = 1

// New returns a client for region; "" takes AWS_REGION, else
// AWS_DEFAULT_REGION. Credentials come from the SDK's default chain, in a
// pod the endpoint the shim serves (AWS_CONTAINER_CREDENTIALS_FULL_URI).
// Buckets are addressed by host name, and in the path only when
// AWS_ENDPOINT_URL_S3 is set. With the shim's credential the environment
// names no endpoint, config file or authority: see rill.PinCloudEnv.
func New(ctx context.Context, region string, opts ...Option) (*s3.Client, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if err := pinEnv(); err != nil {
		return nil, err
	}
	for _, name := range []string{"AWS_REGION", "AWS_DEFAULT_REGION"} {
		if region == "" {
			region = os.Getenv(name)
		}
	}
	if region == "" {
		return nil, errors.New("config: region is required (or set AWS_REGION)")
	}
	load := []func(*config.LoadOptions) error{config.WithRegion(region)}
	if o.noInstanceRole {
		load = append(load, config.WithEC2IMDSClientEnableState(imdsDisabled))
	}
	if o.agent != "" {
		load = append(load, config.WithAppID(o.agent))
	}
	cfg, err := config.LoadDefaultConfig(ctx, load...)
	if err != nil {
		return nil, fmt.Errorf("s3 client: %s", Explain(err))
	}
	if o.noInstanceRole && aws.IsCredentialsProvider(cfg.Credentials, &ec2rolecreds.Provider{}) {
		return nil, errors.New("no AWS credentials: give the node an aws credential")
	}
	var unguarded error
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.HTTPClient, unguarded = guard(o.HTTPClient)
		o.UsePathStyle = os.Getenv(endpointEnv) != ""
		if testEndpoint != "" {
			o.BaseEndpoint, o.UsePathStyle = &testEndpoint, true
		}
		// Objects without a whole-object checksum are common: no log line
		// for each.
		o.DisableLogOutputChecksumValidationSkipped = true
	})
	if unguarded != nil {
		return nil, unguarded
	}
	return client, nil
}

// pinEnv keeps a node with its operator's credential from being sent to
// another endpoint by its environment, and says in the log what it removed.
func pinEnv() error {
	gone, err := rill.PinCloudEnv()
	if err != nil {
		return err
	}
	if len(gone) > 0 {
		fmt.Fprintf(os.Stderr, "WARNING: the node has an aws credential, so these variables of its env are not used: %s\n", strings.Join(gone, ", "))
	}
	return nil
}

// guard is what New does to the SDK's client (tests let it fail).
var guard = sameServer

// sameServer is client, but it follows a redirect to the same host and scheme
// only: another server's bytes would pass for the object's, and one on another
// port of the host would get the Authorization header. The answer that
// redirects elsewhere is the result then, an error to the SDK. S3 gives one
// for a bucket of another region. Of the SDK's own settings only its read
// timeout, which is off unless asked for, is not kept. A client that is not
// the SDK's own, which New gives it no way to have, is refused.
func sameServer(client s3.HTTPClient) (s3.HTTPClient, error) {
	b, ok := client.(*awshttp.BuildableClient)
	if !ok {
		return nil, fmt.Errorf("s3 client: redirects of a %T cannot be limited", client)
	}
	return &http.Client{Transport: b.GetTransport(), Timeout: b.GetTimeout(), CheckRedirect: func(r *http.Request, via []*http.Request) error {
		from, status := via[0].URL, r.Response.StatusCode
		if status != http.StatusTemporaryRedirect && status != http.StatusPermanentRedirect || // others change the method
			r.URL.Scheme != from.Scheme || r.URL.Host != from.Host || len(via) >= 10 {
			return http.ErrUseLastResponse
		}
		return nil
	}}, nil
}

// URL names an object, or a prefix: s3://bucket/key, the key as it is.
func URL(bucket, key string) string { return "s3://" + bucket + "/" + key }

// LogURL is URL for a log line: quoted when the key has characters that do
// not print, a line end among them, so that the line stays one.
func LogURL(bucket, key string) string {
	u := URL(bucket, key)
	if strings.ContainsFunc(u, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return strconv.Quote(u)
	}
	return u
}

// Pages lists the pages of in, with keys and prefixes as they are stored.
// It asks S3 for them URL-encoded, since XML cannot carry every character
// a key may have, and decodes them. It ends after an error.
func Pages(ctx context.Context, client *s3.Client, in *s3.ListObjectsV2Input) iter.Seq2[*s3.ListObjectsV2Output, error] {
	encoded := *in
	encoded.EncodingType = types.EncodingTypeUrl
	return func(yield func(*s3.ListObjectsV2Output, error) bool) {
		pages := s3.NewListObjectsV2Paginator(client, &encoded)
		for pages.HasMorePages() {
			page, err := pages.NextPage(ctx)
			if err == nil {
				err = decode(page)
			}
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(page, nil) {
				return
			}
		}
	}
}

// decode decodes the keys and common prefixes of a page, if S3 says that
// they are encoded.
func decode(page *s3.ListObjectsV2Output) error {
	if page.EncodingType != types.EncodingTypeUrl {
		return nil
	}
	var names []**string
	for i := range page.Contents {
		names = append(names, &page.Contents[i].Key)
	}
	for i := range page.CommonPrefixes {
		names = append(names, &page.CommonPrefixes[i].Prefix)
	}
	for _, n := range names {
		s, err := url.QueryUnescape(aws.ToString(*n)) // S3 writes a space as +
		if err != nil {
			return fmt.Errorf("a key of the listing: %w", err)
		}
		*n = &s
	}
	return nil
}

const (
	noBucket    = "no such bucket"
	notAllowed  = "not allowed by the credential's permissions or the bucket's policy"
	otherRegion = "the bucket is in another region: set region to the bucket's"
	badSession  = "S3 does not accept the credential"
)

// words says what the codes of S3 a rill's user can act on mean.
var words = map[string]string{
	"NoSuchKey":                          "no such object",
	"NoSuchBucket":                       noBucket,
	"NotFound":                           "no such bucket or object", // a HEAD answer has no body to tell
	"AccessDenied":                       notAllowed,
	"Forbidden":                          notAllowed, // AccessDenied of a HEAD
	"PermanentRedirect":                  otherRegion,
	"MovedPermanently":                   otherRegion, // PermanentRedirect without a body
	"AuthorizationHeaderMalformed":       otherRegion,
	"TemporaryRedirect":                  "the bucket was just created or is in another region: try again, or set region to the bucket's",
	"IllegalLocationConstraintException": otherRegion,
	"InvalidBucketName":                  "not a valid bucket name",
	"InvalidObjectState":                 "the object is archived: restore it first",
	"ExpiredToken":                       "the credential has expired",
	"InvalidToken":                       badSession,
	"InvalidAccessKeyId":                 badSession,
	"SignatureDoesNotMatch":              badSession,
	"NoSuchUpload":                       "the multipart upload is gone (aborted or completed elsewhere)",
	"SlowDown":                           "S3 asks for fewer requests",
	"InternalError":                      "S3 failed to answer; try again",
}

// Explain puts err in one line that is safe to log. For an answer of S3
// that is its error code and a plain sentence: the message, the request and
// host ids and the request itself are left out. For anything else it is the
// cause without the SDK's wrapping.
func Explain(err error) string {
	if err == nil {
		return ""
	}
	var api smithy.APIError
	var answer s3.ResponseError
	if errors.As(err, &answer) && errors.As(err, &api) {
		code := api.ErrorCode()
		if w, ok := words[code]; ok {
			return code + ": " + w
		}
		var status interface{ HTTPStatusCode() int }
		if errors.As(err, &status) {
			return fmt.Sprintf("%s: S3 refused the request (HTTP %d)", code, status.HTTPStatusCode())
		}
		return code + ": S3 refused the request"
	}
	for _, e := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	// The SDK has no error type for "no credentials"; this is the wrapping
	// of its credentials adapter (TestContainerCredentials watches it).
	if strings.Contains(err.Error(), "get credentials: ") {
		if errors.As(err, &api) { // the credentials endpoint's refusal
			return "no AWS credentials: " + api.ErrorCode() + ": the node's aws credential could not be minted; " +
				"see the node's log lines starting \"credential aws:\" and the Credential's grant"
		}
		return "no AWS credentials: " + cause(err)
	}
	return cause(err)
}

// cause is the innermost error that still says what failed: a network
// error with its address, else the last of the chain.
func cause(err error) string {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err // without the request's URL
	}
	var ne *net.OpError
	if errors.As(err, &ne) {
		return ne.Error()
	}
	for {
		in := errors.Unwrap(err)
		if in == nil {
			return err.Error()
		}
		err = in
	}
}
