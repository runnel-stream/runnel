package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
)

// notShown stands for a message of no known form. Such a message may quote
// a value of a row, with or without quotes around it.
const notShown = "a message not shown here because it may hold values; BigQuery shows it with the job"

// shownReasons are the reasons whose messages speak of tables, permissions
// and limits, never of a value.
var shownReasons = []string{"accessDenied", "accessNotConfigured", "authError", "billingNotEnabled", "billingTierLimitExceeded",
	"blocked", "bytesBilledLimitExceeded", "duplicate", "jobRateLimitExceeded", "notFound", "quotaExceeded", "rateLimitExceeded",
	"required", "resourceInUse", "resourcesExceeded", "responseTooLarge", "stopped", "tableUnavailable"}

// failure is an error BigQuery answered.
type failure struct {
	reason, message, location string
	// sync: the request was refused, so no job read a row.
	sync bool
}

// failureOf is err as BigQuery's answer; nil when it is another error, of
// the connection or the credential.
func failureOf(err error) *failure {
	var je *bigquery.Error
	if errors.As(err, &je) {
		return &failure{reason: je.Reason, message: je.Message, location: je.Location}
	}
	var ge *googleapi.Error
	if !errors.As(err, &ge) {
		return nil
	}
	f := &failure{message: ge.Message, sync: true}
	if len(ge.Errors) > 0 {
		f.reason, f.message = ge.Errors[0].Reason, ge.Errors[0].Message
	}
	if f.reason == "" {
		f.reason = fmt.Sprintf("HTTP %d", ge.Code)
		if t := http.StatusText(ge.Code); t != "" {
			f.reason += " " + t
		}
	}
	return f
}

// explain is an error as the log may have it: BigQuery's reason, its message
// without values, and a hint. id is the job, "" when there is none.
func (c *config) explain(err error, id string) error {
	f := failureOf(err)
	if f == nil {
		return errors.New(requestError(err))
	}
	text := f.reason
	if m := f.plain(c.Mode); m != "" {
		text += ": " + m
	}
	if h := c.hint(f.reason); h != "" {
		text = strings.TrimSuffix(text, ".") + ". " + h
	}
	if id != "" {
		return fmt.Errorf("job %s: %s", id, text)
	}
	return errors.New(text)
}

// inputError is a failed read of stdin, which the client hands on.
type inputError struct{ err error }

func (e inputError) Error() string { return "reading stdin: " + e.err.Error() }
func (e inputError) Unwrap() error { return e.err }

var (
	// uploadRE is a word with an upload's ID, whose holder can go on with
	// the upload.
	uploadRE = regexp.MustCompile(`\S*upload_id\S*`)
	// tokenRE is in the errors of getting a token or finding credentials,
	// which the client's libraries have no common type for.
	tokenRE = regexp.MustCompile(`(?i)fetch token|\b(oauth2(/google)?|auth|credentials|google): |default credentials` +
		`|invalid_(grant|client|scope|rapt|token)|unauthorized_client`)
	expiredRE = regexp.MustCompile(`(?i)invalid_grant|invalid_rapt|expired|revoked`)
	scopeRE   = regexp.MustCompile(`(?i)invalid_scope`)
)

// requestError tells an error that is no answer of BigQuery in the rill's
// own words. Its text is never shown: it has the request's URL, which for an
// upload lets its reader go on with it, or the answer of a token server.
func requestError(err error) string {
	var in inputError
	if errors.As(err, &in) {
		return in.Error()
	}
	for _, e := range []error{context.Canceled, context.DeadlineExceeded, errTimeout} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	var te tokenError
	var na noAnswer
	var gu gaveUp
	switch {
	case errors.As(err, &te):
		return te.Error()
	case errors.As(err, &na):
		return na.Error()
	case errors.As(err, &gu):
		return "gave up after failing again and again: " + requestError(gu.last)
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err // without the URL
	}
	if tokenRE.MatchString(err.Error()) {
		return tokenError{tokenReason(err)}.Error()
	}
	var errno syscall.Errno
	var dns *net.DNSError
	var cert *tls.CertificateVerificationError
	var timeout interface{ Timeout() bool }
	switch {
	case errors.As(err, &errno):
		return "the connection to BigQuery failed: " + errno.Error()
	case errors.As(err, &dns):
		return "the connection to BigQuery failed: its host name could not be looked up"
	case errors.As(err, &cert):
		return "the connection to BigQuery failed: the server's certificate could not be verified"
	case errors.As(err, &timeout) && timeout.Timeout():
		return "the connection to BigQuery failed: timeout"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "the connection to BigQuery broke off"
	}
	for inner := errors.Unwrap(err); inner != nil; inner = errors.Unwrap(err) {
		err = inner
	}
	return fmt.Sprintf("request to BigQuery failed (%T)", err)
}

// tokenReason tells why there is no token, without what a server said.
func tokenReason(err error) string {
	const needs = "credentials: {gcp: <name>}"
	var timeout interface{ Timeout() bool }
	switch text := err.Error(); {
	case strings.Contains(text, "could not find default credentials"):
		return "the node has no Google credential; it needs " + needs
	case scopeRE.MatchString(text):
		return "it does not allow the scope https://www.googleapis.com/auth/bigquery"
	case expiredRE.MatchString(text):
		return "it has expired or was revoked; renew it"
	case errors.Is(err, syscall.ECONNREFUSED), errors.As(err, &timeout) && timeout.Timeout():
		return "nothing answers where the node gets it; the node has no Google credential if it lacks " + needs
	}
	return "see the node's log lines starting \"credential gcp:\", and whether the Credential is granted to the project; the node needs " + needs
}

// hint is what mostly helps against a reason.
func (c *config) hint(reason string) string {
	switch reason {
	case "accessDenied":
		data := "BigQuery Data Viewer on the datasets the query reads (Data Editor to change them)"
		if c.Mode == modeLoad {
			data = "BigQuery Data Editor on the dataset " + c.Dataset
		}
		return "The service account of the node's gcp credential needs the role BigQuery Job User on the project " + c.Project + " and " + data
	case "accessNotConfigured":
		return "Enable the BigQuery API in the project " + c.Project
	case "notFound":
		return "Check the names, and the config's location: a dataset is only found from the location it is in"
	case "invalidQuery":
		return "Run the query with a dry run in the BigQuery console to see the whole message"
	case "bytesBilledLimitExceeded":
		return "The query would bill more than maximumBytesBilled, so it did not run: read fewer columns or partitions, or raise the limit; dryRun tells what a query scans"
	case "quotaExceeded":
		return "A quota of the project " + c.Project + " is used up: wait for it to be renewed, or raise it under IAM & Admin, Quotas"
	case "rateLimitExceeded", "jobRateLimitExceeded":
		return "Too many requests or jobs at once: start fewer at a time"
	case "responseTooLarge":
		return "The result is too large to be read: write it to a table with CREATE TABLE ... AS SELECT"
	case "resourcesExceeded":
		return "The query needs more memory than BigQuery gives it: avoid an ORDER BY of the whole result, or split the query"
	case "billingNotEnabled":
		return "Link the project " + c.Project + " to a billing account"
	case "duplicate":
		if c.WriteDisposition == writeEmpty {
			return "With writeDisposition empty the table may not have rows yet"
		}
	case "invalid":
		if c.Mode == modeLoad {
			return "No row was loaded"
		}
	}
	return ""
}

func (f *failure) plain(mode string) string {
	msg := uploadRE.ReplaceAllString(strings.Join(strings.Fields(f.message), " "), "…")
	switch {
	case msg == "":
		return ""
	case slices.Contains(shownReasons, f.reason):
		return msg
	case mode == modeLoad && f.sync:
		return msg // of the request: the rows were not looked at
	case mode == modeLoad:
		return loadMessage(msg, f.location)
	}
	return queryMessage(msg)
}

var (
	// analysisRE is how messages about the text of a query begin, which
	// name its columns, functions and words.
	analysisRE = regexp.MustCompile(`^(Syntax error|Unrecognized name|Function not found|Type not found|No matching signature` +
		`|Name \S+ not found inside|Column name \S+ is ambiguous|Column \S+ (is not|in) |Duplicate column names in the result` +
		`|SELECT list expression references column|Query parameter|Table \S+ must be qualified|Cannot access field` +
		`|Could not cast literal|Undeclared query parameters|Dataset \S+ was not found)`)
	// The place in the query, kept when numbers are taken out.
	placeRE = regexp.MustCompile(`( at \[[0-9]+:[0-9]+\])$`)
	// numberRE is a word with a digit in it that does not begin with a
	// letter: a number or date, not a column's name.
	numberRE = regexp.MustCompile(`(^|[^\pL\pN_])[0-9+-][\pL\pN_.:+-]*`)
	// contractionRE is an apostrophe that quotes nothing, as in "couldn't".
	contractionRE = regexp.MustCompile(`n't\b`)
)

// valueErrors are how messages about a value begin; the value follows, so
// nothing else of them is shown.
var valueErrors = []string{"Bad int64 value", "Bad double value", "Bad bool value", "Bad numeric value", "Division by zero",
	"division by zero", "int64 overflow", "double overflow", "numeric overflow", "Invalid timestamp", "Invalid datetime", "Invalid date",
	"Invalid time", "Invalid NUMERIC value", "Invalid BIGNUMERIC value", "Invalid JSON", "Array index", "Scalar subquery produced more than one element",
	"Failed to parse input string", "UPDATE/MERGE must match at most one source row for each target row"}

// queryMessage is the message of a failed query without what it quotes and
// without numbers. Only messages of a known form are shown.
func queryMessage(msg string) string {
	if analysisRE.MatchString(msg) {
		place := placeRE.FindString(msg)
		msg = maskQuoted(strings.TrimSuffix(msg, place))
		return numberRE.ReplaceAllString(msg, "${1}…") + place
	}
	if strings.HasPrefix(msg, "Cannot query over table") {
		return "Cannot query over a table without a filter over its partition column"
	}
	for _, v := range valueErrors {
		if strings.HasPrefix(msg, v) {
			return v
		}
	}
	return notShown
}

// maskQuoted takes out everything from the first quote to the last: a value
// may hold quotes itself.
func maskQuoted(msg string) string {
	plain := contractionRE.ReplaceAllString(msg, "nxt") // of the same length
	const quotes = "\"'`"
	first := strings.IndexAny(plain, quotes)
	if first < 0 {
		return msg
	}
	last := strings.LastIndexAny(plain, quotes)
	if first == last {
		return msg[:first] + "…"
	}
	return msg[:first+1] + "…" + msg[last:]
}

// loadErrors are the known errors of a load job by a part of their message,
// the most telling first. The rill's own words are shown, never the message.
var loadErrors = []struct{ part, text string }{
	{"no such field", "a row has a field that is not a column of the table (ignoreUnknownValues leaves such fields out)"},
	{"missing required field", "a row lacks a required column"},
	{"only optional fields can be set to null", "a row has null for a required column"},
	{"repeated field must be imported as a json array", "a row has a single value for a repeated column"},
	{"array specified for non-repeated field", "a row has an array for a column that is not repeated"},
	{"json object specified for non-record field", "a row has an object for a column that is not a STRUCT"},
	{"convert value", "a value cannot be converted to its column's type"},
	{"could not parse", "a value cannot be read as its column's type"},
	{"unable to parse", "a value cannot be read as its column's type"},
	{"out of range", "a value is out of the range of its column's type"},
	{"does not match table", "the schema does not match the table's"},
	{"invalid field name", "a column would get a name that BigQuery does not allow"},
	{"schema has no field", "no columns are known: the input is empty, or the table has no schema"},
	{"empty schema", "no columns are known: the input is empty, or the table has no schema"},
	{"parser terminated before end of string", "a line is not one JSON object"},
	{"unexpected", "a line is not one JSON object"},
	{"too many errors", "more bad rows than maxBadRecords allows"},
	{"json parsing error", "a line cannot be read as a row"},
	{"error while reading data", "a row cannot be read"},
}

var (
	// fieldRE finds the column a message is about, after what may hold
	// values was cut.
	fieldRE    = regexp.MustCompile(`[Ff]ields?: ?([A-Za-z_][A-Za-z0-9_.]*)`)
	changedRE  = regexp.MustCompile(`Field ([A-Za-z_][A-Za-z0-9_.]*) has changed (type|mode) from ([A-Z0-9_]+) to ([A-Z0-9_]+)`)
	positionRE = regexp.MustCompile(`row starting at position ([0-9]+)`)
	valueRE    = regexp.MustCompile(`(?i)\bvalues?:.*$`)
)

// loadMessage tells a load job's error in the rill's own words, with the
// column and the byte of the input where its row starts. BigQuery's message
// quotes the row's value, in the message or in its location.
func loadMessage(msg, location string) string {
	msg = valueRE.ReplaceAllString(maskQuoted(msg), "")
	location = valueRE.ReplaceAllString(maskQuoted(location), "")
	low := strings.ToLower(msg)
	text := ""
	for _, e := range loadErrors {
		if strings.Contains(low, e.part) {
			text = e.text
			break
		}
	}
	if text == "" {
		return notShown
	}
	var where []string
	if m := changedRE.FindStringSubmatch(msg); m != nil {
		where = append(where, fmt.Sprintf("column %s: %s %s, not %s", m[1], m[2], m[3], m[4]))
	} else if m := fieldRE.FindStringSubmatch(msg); m != nil {
		where = append(where, "column "+strings.TrimRight(m[1], "."))
	} else if m := fieldRE.FindStringSubmatch(location); m != nil {
		where = append(where, "column "+strings.TrimRight(m[1], "."))
	}
	if m := positionRE.FindStringSubmatch(msg); m != nil {
		where = append(where, "in the row that starts at byte "+m[1]+" of the input")
	}
	if len(where) > 0 {
		text += " (" + strings.Join(where, ", ") + ")"
	}
	return text
}

// maxErrors is how many errors of one load are told.
const maxErrors = 5

// loadFailure is a failed load job's error. Its own message mostly says only
// that there were too many bad rows, so the job's other errors come first.
func (c *config) loadFailure(st *bigquery.JobStatus, id string) error {
	err := c.explain(st.Err(), id)
	if more := c.rowErrors(st.Errors); more != "" {
		return fmt.Errorf("%w. BigQuery's errors: %s", err, more)
	}
	return err
}

// rowErrors tells the different errors among errs.
func (c *config) rowErrors(errs []*bigquery.Error) string {
	var out []string
	for _, e := range errs {
		f := failureOf(e)
		if s := f.reason + ": " + f.plain(c.Mode); !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	if n := len(out); n > maxErrors {
		out = append(out[:maxErrors], fmt.Sprintf("and %d more", n-maxErrors))
	}
	return strings.Join(out, "; ")
}
