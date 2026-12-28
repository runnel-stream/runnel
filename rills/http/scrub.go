package main

import (
	"encoding/base64"
	"encoding/json"
	"html"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"runnel.stream/runnel/rills/internal/rill"
)

// minSecret is the fewest characters of a secret that is scrubbed. Taking out
// a shorter one, such as 4, would garble the log and show what it is.
const minSecret = 6

// scrubber takes secrets out of a text before it is logged. It keeps every
// value it was given: after a credential file is rewritten, a server may
// still name the value before.
type scrubber struct{ secrets []string }

// add makes the scrubber take out secret and its base64 form, also as a URL,
// a quoted string, JSON or HTML writes them.
func (s *scrubber) add(secret string) {
	// Around a header's value blanks are not sent, and a server may leave
	// out the = that ends a base64 text.
	s.addText(strings.TrimSpace(secret))
	s.addText(strings.TrimRight(base64.StdEncoding.EncodeToString([]byte(secret)), "="))
	s.addText(strings.TrimRight(base64.URLEncoding.EncodeToString([]byte(secret)), "="))
}

// lowerEscapes is text with its percent escapes in lower case (%2f for %2F),
// as some servers write them.
func lowerEscapes(text string) string {
	b := []byte(text)
	for i := 0; i+2 < len(b); i++ {
		if b[i] == '%' {
			b[i+1], b[i+2] = lower(b[i+1]), lower(b[i+2])
			i += 2
		}
	}
	return string(b)
}

func lower(c byte) byte {
	if 'A' <= c && c <= 'F' {
		return c + 'a' - 'A'
	}
	return c
}

func (s *scrubber) addText(text string) {
	if len(text) < minSecret || slices.Contains(s.secrets, text) {
		return
	}
	quoted := strconv.Quote(text)
	plainJSON, _ := rill.Marshal(text)
	htmlJSON, _ := json.Marshal(text) // & as \u0026
	forms := []string{text, url.QueryEscape(text), url.PathEscape(text), quoted[1 : len(quoted)-1],
		string(plainJSON[1 : len(plainJSON)-1]), string(htmlJSON[1 : len(htmlJSON)-1]), html.EscapeString(text)}
	// Some JSON writers put \/ for /, and some servers write escapes in
	// lower case.
	for _, v := range forms[:] {
		forms = append(forms, strings.ReplaceAll(v, "/", `\/`), lowerEscapes(v))
	}
	for _, v := range forms {
		if !slices.Contains(s.secrets, v) {
			s.secrets = append(s.secrets, v)
		}
	}
	// Longest first: a secret inside another must not break that one up.
	slices.SortFunc(s.secrets, func(a, b string) int { return len(b) - len(a) })
}

func (s *scrubber) scrub(text string) string {
	for _, v := range s.secrets {
		text = strings.ReplaceAll(text, v, "***")
	}
	return text
}
