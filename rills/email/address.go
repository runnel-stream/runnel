package main

import (
	"errors"
	"fmt"
	"net/mail"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rowtemplate"
)

const (
	maxAddress = 254 // characters, RFC 5321's limit of a path
	maxName    = 200 // characters of a display name
)

// addressRE is stricter than net/mail, which also takes a quoted local part:
// net/smtp writes the address as it is between < and >, where one such as
// "a> X=<b"@c would add to the command.
var addressRE = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+/=?^_`{|}~.-]+@[A-Za-z0-9-]+(\\.[A-Za-z0-9-]+)*$")

var errControl = errors.New("has a line break or another control character, which a header of an email must not hold")

func hasControl(s string) bool { return strings.ContainsFunc(s, unicode.IsControl) }

// parseAddress reads one address, with or without a display name. Its errors
// do not quote it.
func parseAddress(s string) (*mail.Address, error) {
	if strings.TrimSpace(s) == "" {
		return nil, errors.New("is empty, want an email address")
	}
	if hasControl(s) {
		return nil, errControl
	}
	a, err := mail.ParseAddress(s)
	if err != nil {
		return nil, errors.New("is not one email address, such as ann@example.com or Ann <ann@example.com>")
	}
	return a, checkAddress(a)
}

func checkAddress(a *mail.Address) error {
	// The name may have been written as encoded words: look at what they say.
	if hasControl(a.Name) {
		return errControl
	}
	if utf8.RuneCountInString(a.Name) > maxName {
		return fmt.Errorf("has a name of more than %d characters", maxName)
	}
	if !isASCII(a.Address) {
		return errors.New("has a character that is not ASCII in its address, which is not supported (write such a domain in its xn-- form)")
	}
	// "=?" begins an encoded word, which some programs decode in an address
	// too: it would name another one there.
	if strings.Contains(a.Address, "=?") {
		return errors.New("has =? in its address, which is not supported")
	}
	if len(a.Address) > maxAddress || !addressRE.MatchString(a.Address) {
		return errors.New("is not an address this rill can send to")
	}
	return nil
}

// addressTemplate makes one address of a row.
type addressTemplate struct {
	whole *rowtemplate.Template
	// Of a template NAME <ADDRESS> each part is filled in by itself, so that
	// a name can be any text and cannot change the address.
	name, addr *rowtemplate.Template
}

func (m *emails) address(label, s string) (*addressTemplate, error) {
	t := &addressTemplate{}
	var err error
	if t.whole, err = m.template(label, s); err != nil {
		return nil, err
	}
	if t.whole.Fixed() {
		if _, err := parseAddress(s); err != nil {
			return nil, fmt.Errorf("config: %s: %v", label, err)
		}
		return t, nil
	}
	s = strings.TrimSpace(s)
	if i := strings.LastIndex(s, "<"); i > 0 && strings.HasSuffix(s, ">") {
		name := strings.TrimSpace(s[:i])
		if len(name) >= 2 && name[0] == '"' && name[len(name)-1] == '"' {
			name = name[1 : len(name)-1]
		}
		if t.name, err = rowtemplate.Parse(name); err != nil {
			return nil, fmt.Errorf("config: %s: %v", label, err)
		}
		if t.addr, err = rowtemplate.Parse(s[i+1 : len(s)-1]); err != nil {
			return nil, fmt.Errorf("config: %s: %v", label, err)
		}
	}
	return t, nil
}

func (t *addressTemplate) render(row any) (*mail.Address, error) {
	if t.addr == nil {
		s, err := fill(t.whole, row, nil, maxHeaderValue)
		if err != nil {
			return nil, err
		}
		return parseAddress(s)
	}
	name, err := fill(t.name, row, nil, maxHeaderValue)
	if err != nil {
		return nil, err
	}
	s, err := fill(t.addr, row, nil, maxHeaderValue)
	if err != nil {
		return nil, err
	}
	a, err := parseAddress(s)
	if err != nil {
		return nil, err
	}
	if a.Name != "" {
		return nil, errors.New("has a name inside its < >")
	}
	a.Name = strings.TrimSpace(name)
	return a, checkAddress(a)
}

func isASCII(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool { return r >= utf8.RuneSelf })
}
