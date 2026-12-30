package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/smithy-go"
)

const (
	noQueue    = "no such queue in this region, or the credential may not see it"
	notAllowed = "not allowed by the credential's permissions or the queue's policy"
	badSession = "SQS does not accept the credential"
	kmsRights  = "the credential needs kms:Decrypt, and to send also kms:GenerateDataKey, on the queue's KMS key"
)

// words says what the codes a rill's user can act on mean.
var words = map[string]string{
	"QueueDoesNotExist":           noQueue,
	"NonExistentQueue":            noQueue,
	"AccessDenied":                notAllowed,
	"AccessDeniedException":       notAllowed,
	"KmsAccessDenied":             kmsRights,
	"KMS.AccessDeniedException":   kmsRights,
	"ExpiredToken":                "the credential has expired",
	"ExpiredTokenException":       "the credential has expired",
	"InvalidClientTokenId":        badSession,
	"UnrecognizedClientException": badSession,
	"SignatureDoesNotMatch":       badSession,
	"InvalidSignatureException":   badSession,
	"OverLimit":                   "too many messages of the queue are received and not deleted, by all its consumers together",
	"RequestThrottled":            "SQS asks for fewer requests",
}

// describe is an error code of SQS and its message, in one line that is safe
// to log.
func describe(code, message string) string {
	code, _, _ = strings.Cut(code, ";") // ";Sender" of the older protocol
	code = strings.TrimPrefix(strings.TrimPrefix(code, "AWS.SimpleQueueService."), "com.amazonaws.sqs#")
	if w, ok := words[code]; ok {
		code += ": " + w
		if w == badSession {
			// The message for a signature quotes the request, the
			// session's token with it.
			return code
		}
	}
	const most = 400
	if message = strings.TrimSpace(message); message == "" || strings.Contains(strings.ToLower(message), "x-amz-") {
		return code
	}
	if len(message) > most {
		message = strings.ToValidUTF8(message[:most], "") + "…"
	}
	return code + ": " + message
}

// serviceCode is the error code when err is an answer of SQS, else "".
func serviceCode(err error) string {
	var answer *awshttp.ResponseError
	var api smithy.APIError
	if errors.As(err, &answer) && errors.As(err, &api) {
		return api.ErrorCode()
	}
	return ""
}

// refused tells whether err is an answer that says that the request was not
// carried out. Without one, or after an error of the service itself, it may
// have been.
func refused(err error) bool {
	var answer *awshttp.ResponseError
	return serviceCode(err) != "" && errors.As(err, &answer) && answer.HTTPStatusCode() < http.StatusInternalServerError
}

// explain puts err in words that are safe to log: without the request's id
// and the SDK's wrapping.
func explain(err error) string {
	var api smithy.APIError
	if serviceCode(err) != "" && errors.As(err, &api) {
		return describe(api.ErrorCode(), api.ErrorMessage())
	}
	for _, e := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	// The SDK has no error type for "no credentials"; this is the wrapping
	// of its credentials adapter (TestCredentialRefused watches it).
	if strings.Contains(err.Error(), "get credentials: ") {
		if errors.As(err, &api) {
			return "no AWS credentials: " + api.ErrorCode() + ": the node's aws credential could not be minted; " +
				"see the node's log lines starting \"credential aws:\" and the Credential's grant"
		}
		return "no AWS credentials: " + cause(err)
	}
	return cause(err)
}

// cause is the innermost error that still says what failed: a network error
// with its address, else the last of the chain.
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
