package broker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/aws-sdk-go-v2/service/sts/types"
	"github.com/aws/smithy-go"

	"runnel.stream/runnel/api/v1alpha1"
)

// Secret keys of the aws sources.
const (
	awsAccessKeyID     = "accessKeyId"
	awsSecretAccessKey = "secretAccessKey"
)

// awsDefaultRegion is the STS region of a credential that names none.
const awsDefaultRegion = "us-east-1"

// policyVersion is the IAM policy language version of a session policy.
const policyVersion = "2012-10-17"

// awsMinter mints aws-keys (GetSessionToken, unscoped) or, with
// assumeRole, aws-assume-role (AssumeRole with a session policy of the
// need's permissions), from the Secret's access key. Both last an hour.
type awsMinter struct {
	src        Sources
	assumeRole bool
}

func (m *awsMinter) Mint(ctx context.Context, cred *v1alpha1.Credential, secret map[string][]byte, req MintRequest) (*Minted, error) {
	id := strings.TrimSpace(string(secret[awsAccessKeyID]))
	key := strings.TrimSpace(string(secret[awsSecretAccessKey]))
	if id == "" || key == "" {
		return nil, permanent("the Secret needs "+awsAccessKeyID+" and "+awsSecretAccessKey, nil)
	}
	src := cred.Spec.Source
	region := src.Region
	if region == "" {
		region = awsDefaultRegion
	}
	opts := sts.Options{
		Region:      region,
		Credentials: credentials.NewStaticCredentialsProvider(id, key, ""),
		HTTPClient:  m.src.HTTPClient,
		// No retries here: the shim asks again, minutes before its
		// credential expires.
		Retryer: aws.NopRetryer{},
	}
	if m.src.STSEndpoint != "" {
		opts.BaseEndpoint = aws.String(m.src.STSEndpoint)
	}
	client := sts.New(opts)
	seconds := aws.Int32(int32(mintLifetime.Seconds()))

	var c *types.Credentials
	if m.assumeRole {
		if src.RoleARN == "" {
			return nil, permanent("aws-assume-role needs source.roleARN", nil)
		}
		policy, err := sessionPolicy(req.Permissions)
		if err != nil {
			return nil, err
		}
		in := &sts.AssumeRoleInput{
			RoleArn:         aws.String(src.RoleARN),
			RoleSessionName: aws.String(orDefault(req.SessionName, "runnel")),
			Policy:          aws.String(policy),
			DurationSeconds: seconds,
		}
		if src.ExternalID != "" {
			in.ExternalId = aws.String(src.ExternalID)
		}
		out, err := client.AssumeRole(ctx, in)
		if err != nil {
			return nil, stsError("sts AssumeRole", err)
		}
		c = out.Credentials
	} else {
		out, err := client.GetSessionToken(ctx, &sts.GetSessionTokenInput{DurationSeconds: seconds})
		if err != nil {
			return nil, stsError("sts GetSessionToken", err)
		}
		c = out.Credentials
	}
	if c == nil || c.AccessKeyId == nil || c.SecretAccessKey == nil || c.SessionToken == nil || c.Expiration == nil {
		return nil, transient("sts: answer has no credentials", nil)
	}
	return &Minted{AccessKeyID: *c.AccessKeyId, SecretAccessKey: *c.SecretAccessKey, SessionToken: *c.SessionToken, Expiry: *c.Expiration}, nil
}

// sessionPolicy is the session policy of an AssumeRole session: one
// statement allowing p's actions on p's resources ("*" when it names none:
// the role's own policies still bound the session). A need without actions
// is refused at apply; here it is refused again rather than minting an
// unscoped session.
func sessionPolicy(p *v1alpha1.AWSPermissions) (string, error) {
	if p == nil || len(p.Actions) == 0 {
		return "", permanent("aws-assume-role: the need lists no permissions for the session policy", nil)
	}
	resources := p.Resources
	if len(resources) == 0 {
		resources = []string{"*"}
	}
	type statement struct {
		Effect   string   `json:"Effect"`
		Action   []string `json:"Action"`
		Resource []string `json:"Resource"`
	}
	b, err := json.Marshal(struct {
		Version   string      `json:"Version"`
		Statement []statement `json:"Statement"`
	}{policyVersion, []statement{{"Allow", p.Actions, resources}}})
	if err != nil {
		return "", permanent("aws-assume-role: session policy not made", err)
	}
	return string(b), nil
}

// stsError is the SourceError of a failed STS call: the error code STS
// names (AccessDenied, InvalidClientTokenId, ...), never its message,
// which may echo the key. Throttling, 429 and 5xx are transient.
func stsError(what string, err error) error {
	var re *awshttp.ResponseError
	var ae smithy.APIError
	code := ""
	if errors.As(err, &ae) {
		code = ae.ErrorCode()
		if !isErrorCode(code) {
			code = ""
		}
	}
	if !errors.As(err, &re) || re.HTTPStatusCode() == 0 {
		if code != "" {
			return permanent(what+": "+code, err)
		}
		return unreachable(what, err)
	}
	if _, throttled := retry.DefaultThrottleErrorCodes[code]; throttled {
		return transient(what+": "+code, err)
	}
	return statusError(what, re.HTTPStatusCode(), code, err)
}

// isErrorCode is whether code looks like an AWS error code: a word of
// letters, digits and dots, at most 64 bytes.
func isErrorCode(code string) bool {
	return code != "" && len(code) <= 64 && !strings.ContainsFunc(code, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '.'
	})
}

func orDefault(s, def string) string {
	if s == "" {
		return def
	}
	return s
}
