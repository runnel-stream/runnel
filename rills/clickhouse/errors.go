package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// Codes of the server's errors that the rill knows.
const (
	codeUnknownSetting = 115
	codeReadonly       = 164
	codeTooManyQueries = 202
	codeConstraint     = 452
)

// serverError is an error of the server: its code, the code's name, and its
// whole message, which is never logged as it is.
type serverError struct {
	code int // 0: not known
	name string
	text string
}

var (
	codeRE = regexp.MustCompile(`Code: ([0-9]{1,6})\. DB::`)
	// The name stands at the message's end, before the server's version.
	nameRE     = regexp.MustCompile(`\(([A-Z][A-Z0-9_]{2,80})\)\s*\(version [0-9]`)
	rowRE      = regexp.MustCompile(`\(at row ([0-9]{1,9})\)`)
	positionRE = regexp.MustCompile(`failed at position ([0-9]{1,9})`)
	queryIDRE  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,100}$`)
	numberRE   = regexp.MustCompile(`[\pL\pN_.:+\\-]*\pN[\pL\pN_.:+\\-]*`)
	// An apostrophe that quotes nothing, as in "it's".
	contractionRE = regexp.MustCompile(`(n't|\pL's)( |$)`)
	quotedNameRE  = regexp.MustCompile("^[`'\"]([A-Za-z_][A-Za-z0-9_.]{0,200})[`'\"]")
)

// parseError reads an error out of a text of the server; header is the header
// X-ClickHouse-Exception-Code, "" without one.
func parseError(header, text string) *serverError {
	e := &serverError{text: text}
	if n, err := strconv.Atoi(header); err == nil && n > 0 {
		e.code = n
	} else if m := codeRE.FindStringSubmatch(text); m != nil {
		e.code, _ = strconv.Atoi(m[1])
	}
	if all := nameRE.FindAllStringSubmatch(text, -1); all != nil {
		e.name = all[len(all)-1][1]
	}
	return e
}

// about names the error by what is never a value: its code and name.
func (e *serverError) about() string {
	if e.code == 0 {
		return "a ClickHouse error of an unknown code"
	}
	s := fmt.Sprintf("ClickHouse error %d", e.code)
	if e.name != "" {
		s += " " + e.name
	}
	return s
}

// shown are the codes whose message is about the statement, the user or the
// server, so that its beginning can be logged. The message of any other may
// quote a row or a parameter, in quotes or without.
var shown = map[int]bool{
	16:                 true, // NO_SUCH_COLUMN_IN_TABLE
	42:                 true, // NUMBER_OF_ARGUMENTS_DOESNT_MATCH
	43:                 true, // ILLEGAL_TYPE_OF_ARGUMENT
	46:                 true, // UNKNOWN_FUNCTION
	47:                 true, // UNKNOWN_IDENTIFIER
	60:                 true, // UNKNOWN_TABLE
	81:                 true, // UNKNOWN_DATABASE
	codeUnknownSetting: true,
	159:                true, // TIMEOUT_EXCEEDED
	codeReadonly:       true,
	codeTooManyQueries: true,
	215:                true, // NOT_AN_AGGREGATE
	241:                true, // MEMORY_LIMIT_EXCEEDED
	242:                true, // TABLE_IS_READ_ONLY
	252:                true, // TOO_MANY_PARTS
	386:                true, // NO_COMMON_TYPE
	codeConstraint:     true,
	456:                true, // UNKNOWN_QUERY_PARAMETER
	497:                true, // ACCESS_DENIED
}

// hints say what to do about a code whose message is not shown, or does not
// say it.
var hints = map[int]string{
	117:          "a row does not fit the table; it may have a field that is not a column",
	192:          "the server refuses the login",
	193:          "the server refuses the login",
	194:          "the server wants a login: name a static credential in credential",
	252:          "larger batches make fewer parts: raise batchRows",
	457:          "a value in params does not fit the type of its placeholder",
	516:          "the server refuses the login",
	codeReadonly: "the user may not change settings",
}

const maxShown = 300 // characters of a server's text in the log

// detail is what can be logged of the message. The start is shown for the
// codes of shown only: up to the first quote, and without numbers. A name in
// quotes is added if the config has it.
func (e *serverError) detail(c *config) string {
	if e.code == 62 { // SYNTAX_ERROR: it quotes the whole statement
		if m := positionRE.FindStringSubmatch(e.text); m != nil && c.Mode == modeQuery {
			return "at character " + m[1] + " of sql"
		}
		return ""
	}
	if !shown[e.code] {
		return ""
	}
	_, text, ok := strings.Cut(e.text, "DB::Exception: ")
	if !ok {
		return ""
	}
	// What was going on is told with the values it was going on with.
	for _, end := range []string{"\n", " (" + e.name + ")", "While ", "while ", " in scope ", "In scope ", "Stack trace"} {
		text, _, _ = strings.Cut(text, end)
	}
	plain := contractionRE.ReplaceAllStringFunc(text, func(s string) string { return strings.Replace(s, "'", "x", 1) })
	head, name := text, ""
	if i := strings.IndexAny(plain, "'\"`"); i >= 0 {
		head = text[:i]
		if m := quotedNameRE.FindStringSubmatch(text[i:]); m != nil && c.names(m[1]) {
			name = m[1]
		} else {
			name = "…"
		}
	}
	for _, v := range c.Params {
		if holdsText(head, v) {
			return ""
		}
	}
	head = strings.TrimRight(numberRE.ReplaceAllString(head, "…"), " :,.") + " " + name
	n := 0
	for i := range head {
		if n++; n > maxShown {
			head = head[:i] + "…"
			break
		}
	}
	return strings.TrimSpace(head)
}

// names reports whether the config itself has name, as a whole word.
func (c *config) names(name string) bool {
	toks, _ := tokens(c.SQL + " " + c.Table + " " + strings.Join(c.Columns, " "))
	for _, t := range toks {
		if t.text == name {
			return true
		}
	}
	return name == c.Table || name == c.Database
}

// holdsText reports whether text has one of the texts in the JSON value raw.
func holdsText(text string, raw json.RawMessage) bool {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return true
	}
	var has func(any) bool
	has = func(v any) bool {
		switch v := v.(type) {
		case string:
			return v != "" && strings.Contains(text, v)
		case []any:
			for _, e := range v {
				if has(e) {
					return true
				}
			}
		}
		return false
	}
	return has(v)
}

// isException reports whether row is an error written as a row: an object
// whose one field is exception, with the server's message.
func isException(row []byte) (string, bool) {
	if !bytes.HasPrefix(row, []byte(`{"exception":`)) {
		return "", false
	}
	var fields map[string]json.RawMessage
	var text string
	if json.Unmarshal(row, &fields) != nil || len(fields) != 1 || json.Unmarshal(fields["exception"], &text) != nil {
		return "", false
	}
	return text, codeRE.MatchString(text)
}

// connectError is the error of a connection that could not be made. That of a
// certificate says what to do and nothing of what is in the certificate.
func (c *config) connectError(err error) error {
	err = urlless(err)
	var ve *tls.CertificateVerificationError
	if !errors.As(err, &ve) {
		if strings.Contains(err.Error(), "server gave HTTP response to HTTPS client") {
			return fmt.Errorf("connecting to %s: the server does not speak TLS on this port (HTTPS is on %d by default)", c.addr(), defaultPort)
		}
		return fmt.Errorf("connecting to %s: %w", c.addr(), err)
	}
	why := "it could not be verified"
	var host x509.HostnameError
	var unknown x509.UnknownAuthorityError
	var invalid x509.CertificateInvalidError
	switch {
	case errors.As(err, &host):
		why = "it is not for the name the node connects to (if the host is an address or a proxy, set tlsServerName to a name in the certificate that the credential's key hosts has too)"
	case errors.As(err, &unknown):
		why = "its certificate authority is not known (put it, in PEM form, in the key ca of the credential)"
	case errors.As(err, &invalid) && invalid.Reason == x509.Expired:
		why = "it has expired or is not valid yet"
	}
	return fmt.Errorf("connecting to %s: the server's certificate was not trusted: %s", c.addr(), why)
}

// urlless is err without the URL net/http puts in it, which has the values of
// the parameters.
func urlless(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}
