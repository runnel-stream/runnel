package main

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"html"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net/mail"
	"net/textproto"
	"strings"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rowtemplate"
)

const (
	maxSubject  = 500 // characters
	maxFilename = 150 // bytes, of which one takes up to three in the header
	lineLength  = 76  // of header lines and base64
	// maxHeaderValue is the bytes a header's template may make: more than
	// any of them may have in the end.
	maxHeaderValue = 4096
)

// email is one email's content, made of a row.
type email struct {
	to, cc, replyTo []*mail.Address
	envelope        []envelopeAddress // to, cc and bcc, each address once
	subject         string
	text, html      *string
	filename        string // "": no attachment
	fileType        string
	file            []byte
}

type envelopeAddress struct{ label, addr string }

// make is the email of row, without its attachment.
func (m *emails) make(row any) (*email, error) {
	e := &email{}
	seen := map[string]bool{}
	for _, r := range m.recipients {
		a, err := r.t.render(row)
		if err != nil {
			return nil, fmt.Errorf("%s: %v", r.label, err)
		}
		switch r.field {
		case "to":
			e.to = append(e.to, a)
		case "cc":
			e.cc = append(e.cc, a)
		}
		if !seen[a.Address] {
			seen[a.Address] = true
			e.envelope = append(e.envelope, envelopeAddress{r.label, a.Address})
		}
	}
	if m.replyTo != nil {
		a, err := m.replyTo.render(row)
		if err != nil {
			return nil, fmt.Errorf("replyTo: %v", err)
		}
		e.replyTo = []*mail.Address{a}
	}
	s, err := fill(m.subject, row, nil, maxHeaderValue)
	if err != nil {
		return nil, fmt.Errorf("subject: %v", err)
	}
	if e.subject, err = checkSubject(s); err != nil {
		return nil, fmt.Errorf("subject: %v", err)
	}
	if e.text, err = body("text", m.text, row, nil); err != nil {
		return nil, err
	}
	if e.html, err = body("html", m.html, row, html.EscapeString); err != nil {
		return nil, err
	}
	if m.filename != nil {
		if e.filename, err = fill(m.filename, row, nil, maxHeaderValue); err != nil {
			return nil, fmt.Errorf("attachRows.filename: %v", err)
		}
		if err = checkFilename(e.filename); err != nil {
			return nil, fmt.Errorf("attachRows.filename: %v", err)
		}
	}
	return e, nil
}

func body(name string, t *rowtemplate.Template, row any, esc rowtemplate.Escaper) (*string, error) {
	if t == nil {
		return nil, nil
	}
	s, err := fill(t, row, esc, maxBody)
	if err != nil {
		return nil, fmt.Errorf("%s: %v", name, err)
	}
	return &s, nil
}

// fill fills t from row, up to limit bytes.
func fill(t *rowtemplate.Template, row any, esc rowtemplate.Escaper, limit int) (string, error) {
	s, err := t.RenderMax(row, esc, limit)
	if errors.Is(err, rowtemplate.ErrTooLong) {
		if limit == maxBody {
			return "", fmt.Errorf("it has more than %d MiB: send less, or attach the rows with attachRows", maxBody>>20)
		}
		return "", fmt.Errorf("it has more than %d bytes", limit)
	}
	return s, err
}

func checkSubject(s string) (string, error) {
	if hasControl(s) {
		return "", errControl
	}
	if n := utf8.RuneCountInString(s); n > maxSubject {
		return "", fmt.Errorf("it has %d characters, want at most %d", n, maxSubject)
	}
	return strings.TrimSpace(s), nil
}

func checkFilename(s string) error {
	switch {
	case hasControl(s):
		return errControl
	case strings.TrimSpace(s) == "" || s == "." || s == ".." || strings.ContainsAny(s, `/\`):
		return errors.New("it is not a file's name: it must not be empty and has no / or \\")
	case len(s) > maxFilename:
		return fmt.Errorf("it has more than %d bytes", maxFilename)
	}
	return nil
}

// newMessageID is an ID for an email that nothing can recognise again.
func newMessageID() string { return "runnel." + rand.Text() }

// encode is e as RFC 5322 has it, lines ending in CRLF. Everything of it is
// ASCII.
func (e *email) encode(from *mail.Address, id string, now time.Time) ([]byte, error) {
	var b bytes.Buffer
	b.Grow(len(e.file)/3*4 + len(e.file)/20 + 4096)
	domain := from.Address[strings.LastIndex(from.Address, "@")+1:]
	header := func(name, value string) { fmt.Fprintf(&b, "%s: %s\r\n", name, value) }
	header("Date", now.Format("Mon, 02 Jan 2006 15:04:05 -0700"))
	header("Message-ID", "<"+id+"@"+domain+">")
	header("From", addressList(from))
	if len(e.replyTo) > 0 {
		header("Reply-To", addressList(e.replyTo...))
	}
	if len(e.to) > 0 {
		header("To", addressList(e.to...))
	}
	if len(e.cc) > 0 {
		header("Cc", addressList(e.cc...))
	}
	if len(e.to)+len(e.cc) == 0 {
		header("To", "undisclosed-recipients:;")
	}
	header("Subject", unstructured(e.subject, len("Subject: ")))
	// Keeps vacation programs from answering.
	header("Auto-Submitted", "auto-generated")
	header("MIME-Version", "1.0")

	// create writes a part's header and returns where its content goes.
	create := func(h textproto.MIMEHeader) (io.Writer, error) {
		for _, k := range []string{"Content-Type", "Content-Transfer-Encoding"} {
			if v := h.Get(k); v != "" {
				header(k, v)
			}
		}
		b.WriteString("\r\n")
		return &b, nil
	}
	if e.filename == "" {
		err := e.bodies(create)
		return b.Bytes(), err
	}
	mw := multipart.NewWriter(&b)
	if _, err := create(multipartHeader("mixed", mw)); err != nil {
		return nil, err
	}
	if err := e.bodies(mw.CreatePart); err != nil {
		return nil, err
	}
	w, err := mw.CreatePart(textproto.MIMEHeader{
		"Content-Type":              {e.fileType},
		"Content-Transfer-Encoding": {"base64"},
		"Content-Disposition":       {mime.FormatMediaType("attachment", map[string]string{"filename": e.filename})},
	})
	if err != nil {
		return nil, err
	}
	if err := writeBase64(w, e.file); err != nil {
		return nil, err
	}
	err = mw.Close()
	return b.Bytes(), err
}

// bodies writes text and html, as alternatives when there are both.
func (e *email) bodies(create func(textproto.MIMEHeader) (io.Writer, error)) error {
	if e.text != nil && e.html != nil {
		// The header, which names the boundary, comes before the writer.
		boundary := multipart.NewWriter(io.Discard)
		w, err := create(multipartHeader("alternative", boundary))
		if err != nil {
			return err
		}
		mw := multipart.NewWriter(w)
		if err := mw.SetBoundary(boundary.Boundary()); err != nil {
			return err
		}
		if err := writeText(mw.CreatePart, "plain", *e.text); err != nil {
			return err
		}
		if err := writeText(mw.CreatePart, "html", *e.html); err != nil {
			return err
		}
		return mw.Close()
	}
	if e.html != nil {
		return writeText(create, "html", *e.html)
	}
	return writeText(create, "plain", *e.text)
}

func multipartHeader(kind string, mw *multipart.Writer) textproto.MIMEHeader {
	return textproto.MIMEHeader{"Content-Type": {"multipart/" + kind + ";\r\n boundary=" + mw.Boundary()}}
}

func writeText(create func(textproto.MIMEHeader) (io.Writer, error), kind, s string) error {
	w, err := create(textproto.MIMEHeader{
		"Content-Type":              {"text/" + kind + "; charset=utf-8"},
		"Content-Transfer-Encoding": {"quoted-printable"},
	})
	if err != nil {
		return err
	}
	q := quotedprintable.NewWriter(w)
	if _, err := io.WriteString(q, s); err != nil {
		return err
	}
	if err := q.Close(); err != nil {
		return err
	}
	_, err = io.WriteString(w, "\r\n")
	return err
}

func writeBase64(w io.Writer, b []byte) error {
	const raw = lineLength / 4 * 3
	line := make([]byte, 0, lineLength+2)
	for len(b) > 0 {
		n := min(raw, len(b))
		line = append(base64.StdEncoding.AppendEncode(line[:0], b[:n]), "\r\n"...)
		if _, err := w.Write(line); err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

// addressList is addresses for a header, one on each line.
func addressList(list ...*mail.Address) string {
	var out []string
	for _, a := range list {
		switch {
		case a.Name == "":
			out = append(out, a.Address)
		case plainText(a.Name):
			out = append(out, a.String())
		default:
			out = append(out, encodedWords(a.Name)+"\r\n <"+a.Address+">")
		}
	}
	return strings.Join(out, ",\r\n ")
}

// plainText reports whether s means itself in a header: "=?" would begin an
// encoded word.
func plainText(s string) bool { return isASCII(s) && !strings.Contains(s, "=?") }

// unstructured is a header's text, folded; before is the length of what
// stands before it on its line.
func unstructured(s string, before int) string {
	if !plainText(s) {
		return encodedWords(s)
	}
	var b strings.Builder
	line := before
	words := strings.Split(s, " ")
	for i, word := range words {
		if i > 0 {
			// A line is folded at a single space only: the spaces at a line's
			// end can get lost on the way, and no line may be all spaces.
			if word != "" && words[i-1] != "" && line+1+len(word) > lineLength {
				b.WriteString("\r\n")
				line = 0
			}
			b.WriteByte(' ')
			line++
		}
		b.WriteString(word)
		line += len(word)
	}
	return b.String()
}

// encodedWords is s in RFC 2047's encoded words, one on each line.
// mime.WordEncoder writes them all on one line, which can get too long.
func encodedWords(s string) string {
	const chunk = 39 // bytes: with the header's name less than lineLength
	var words []string
	word := func(s string) {
		words = append(words, "=?utf-8?B?"+base64.StdEncoding.EncodeToString([]byte(s))+"?=")
	}
	start := 0
	for i, r := range s {
		if i+utf8.RuneLen(r)-start > chunk {
			word(s[start:i])
			start = i
		}
	}
	word(s[start:])
	return strings.Join(words, "\r\n ")
}
