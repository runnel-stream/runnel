package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"syscall"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"
)

// maxServerText is how much of a server's error text is shown.
const maxServerText = 300

// explain is err in plain words. A server's error texts can quote documents,
// so none is shown but by serverError.
func explain(err error) error {
	var command driver.Error
	var query driver.QueryFailureError
	var bulk mongo.BulkWriteException
	var write mongo.WriteException
	var concern mongo.WriteConcernError
	var other driver.WriteCommandError
	var refused *refusedError
	var cert *tls.CertificateVerificationError
	var host x509.HostnameError
	var record tls.RecordHeaderError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &refused):
		return refused
	case errors.As(err, &bulk):
		first := mongo.WriteErrors{}
		for _, e := range bulk.WriteErrors {
			first = append(first, e.WriteError)
		}
		return writeError(first, bulk.WriteConcernError)
	case errors.As(err, &write):
		return writeError(write.WriteErrors, write.WriteConcernError)
	case errors.As(err, &concern):
		return writeError(nil, &concern)
	case errors.As(err, &other):
		return serverError(0, "", "a write failed")
	case errors.As(err, &query):
		return serverError(0, "", "the query failed")
	case errors.As(err, &command) && (command.Code != 0 || command.Wrapped == nil):
		return serverError(int(command.Code), command.Name, command.Message)
	case errors.As(err, &host):
		return fmt.Errorf("the server's certificate is not for its address: %w", host)
	case errors.As(err, &cert):
		return fmt.Errorf("the server's certificate is not trusted: %w; for a certificate of a private authority add that authority's PEM as the credential's key ca", cert.Err)
	case errors.As(err, &record):
		return errors.New("the server does not speak TLS on this port: leave tls out if that is meant")
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, syscall.ECONNRESET):
		return errors.New("the server closed the connection: it may want tls, or a client certificate")
	case errors.Is(err, context.DeadlineExceeded):
		return errors.New("no answer in time")
	case command.Wrapped != nil: // the connection's own error
		return explain(command.Wrapped)
	}
	return err
}

// writeError is the first of the errors about rows, or the one about the
// members that should have the writes.
func writeError(rows mongo.WriteErrors, concern *mongo.WriteConcernError) error {
	if len(rows) > 0 {
		return rowError(rows[0])
	}
	if concern != nil {
		return fmt.Errorf("it was written, but not to a majority of the replica set's members: %w", serverError(concern.Code, concern.Name, concern.Message))
	}
	return errors.New("the server refused it without a reason")
}

// hints say what mostly helps against an error of a server.
var hints = map[int]string{
	13:  "the user needs a role on the database, such as read or readWrite; without a credential the server may want a login",
	18:  "the username or password is wrong, or the user is defined in another database than authSource",
	43:  "the server drops the cursor of a query from which nothing was fetched for 10 minutes: a later node is too slow for the batches, so set a smaller batchSize",
	66:  "a row's _id differs from that of the stored document with the same keyFields: leave _id out of the rows",
	121: "the collection has a validation rule that the row breaks",
}

func serverError(code int, name, message string) error {
	text := fmt.Sprintf("MongoDB error %d", code)
	if nameRE.MatchString(name) {
		text += " (" + name + ")"
	}
	if m := masked(message); m != "" {
		text += ": " + m
	}
	if h := hints[code]; h != "" {
		text += " (" + h + ")"
	}
	return errors.New(text)
}

// Codes of a key that is there already.
func isDuplicate(code int) bool { return code == 11000 || code == 11001 || code == 12582 }

var (
	nameRE = regexp.MustCompile(`^[A-Za-z]\w{0,59}$`)
	// indexRE finds the index in the text of a duplicate key error.
	indexRE = regexp.MustCompile(`\bindex: ([A-Za-z0-9_.$-]{1,120})`)
	// apostropheRE is an apostrophe that quotes nothing, as in "can't".
	apostropheRE = regexp.MustCompile(`(\pL)'(t|s|re|ve|ll)\b`)
	// numberRE is a word with a digit in it: a number, a date, an id.
	numberRE = regexp.MustCompile(`[\pL\pN_.:+-]*\pN[\pL\pN_.:+-]*`)
)

// masked is a server's text without what may be a value: all from the first
// quote, bracket or colon on, and words with digits.
func masked(text string) string {
	text = apostropheRE.ReplaceAllString(text, "$1’$2")
	rest := ""
	if i := strings.IndexAny(text, "\"'`{[:"); i >= 0 {
		text, rest = text[:i], "…"
	}
	return cut(numberRE.ReplaceAllString(text, "…"), maxServerText) + rest
}

// cut is text, or its first n bytes.
func cut(text string, n int) string {
	if len(text) <= n {
		return text
	}
	return strings.ToValidUTF8(text[:n], "") + "…"
}

// rowError is what the server has against one row.
func rowError(e mongo.WriteError) error {
	if isDuplicate(e.Code) {
		index := "a unique index"
		if m := indexRE.FindStringSubmatch(e.Message); m != nil {
			index = "the index " + m[1]
		}
		return fmt.Errorf("MongoDB error %d: the collection already has a document with the row's key in %s", e.Code, index)
	}
	return serverError(e.Code, "", e.Message)
}
