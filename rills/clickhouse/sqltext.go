package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// token is a piece of a statement: a word, or one other character. Quoted
// texts and names are the token "'", and comments are none.
type token struct {
	text  string
	at    int
	depth int // of parentheses
}

// tokens splits a statement as far as it takes to find its clauses.
func tokens(sql string) ([]token, error) {
	var out []token
	depth := 0
	for i := 0; i < len(sql); {
		c, rest := sql[i], sql[i:]
		switch {
		case strings.IndexByte(" \t\r\n\f\v", c) >= 0:
			i++
		case strings.HasPrefix(rest, "--"), strings.HasPrefix(rest, "//"), strings.HasPrefix(rest, "# "), strings.HasPrefix(rest, "#!"):
			n := strings.IndexByte(rest, '\n')
			if n < 0 {
				return out, nil
			}
			i += n
		case strings.HasPrefix(rest, "/*"):
			n, open := 2, 1
			for ; open > 0; n++ {
				switch {
				case n >= len(rest):
					return nil, errors.New("a comment is not closed")
				case strings.HasPrefix(rest[n:], "*/"):
					open--
					n++
				case strings.HasPrefix(rest[n:], "/*"):
					open++
					n++
				}
			}
			i += n
		case c == '\'' || c == '"' || c == '`':
			// A doubled quote is two texts next to each other here, which
			// comes to the same.
			n := 1
			for ; n < len(rest) && rest[n] != c; n++ {
				if rest[n] == '\\' {
					n++
				}
			}
			if n >= len(rest) {
				return nil, errors.New("a quoted text or name is not closed")
			}
			out = append(out, token{"'", i, depth})
			i += n + 1
		case c == '$':
			// $tag$ any text $tag$
			n := 1
			for n < len(rest) && isWord(rest[n]) {
				n++
			}
			if n < len(rest) && rest[n] == '$' {
				if end := strings.Index(rest[n+1:], rest[:n+1]); end >= 0 {
					out = append(out, token{"'", i, depth})
					i += n + 1 + end + n + 1
					continue
				}
			}
			out = append(out, token{"$", i, depth})
			i++
		case isWord(c):
			n := 1
			for n < len(rest) && isWord(rest[n]) {
				n++
			}
			out = append(out, token{rest[:n], i, depth})
			i += n
		default:
			switch c {
			case '(', '[', '{':
				depth++
			case ')', ']', '}':
				depth--
			}
			out = append(out, token{rest[:1], i, depth})
			i++
		}
	}
	return out, nil
}

func isWord(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80
}

// first are the words a statement that has rows for a result begins with.
var first = []string{"SELECT", "WITH", "FROM", "(", "SHOW", "DESCRIBE", "DESC", "EXISTS", "EXPLAIN"}

// writesException is the setting that has the server write an error as a row.
const writesException = "http_write_exception_in_output_format"

// selectText is sql without a semicolon at its end, checked to be one
// statement without a FORMAT clause, whose place the rill's own takes. It
// catches mistakes: what a user may do is for the server to decide.
func selectText(sql string) (string, error) {
	toks, err := tokens(sql)
	if err != nil {
		return "", err
	}
	for i, t := range toks {
		if t.text != ";" {
			continue
		}
		for _, u := range toks[i:] {
			if u.text != ";" {
				return "", errors.New("it has more than one statement: a node runs one")
			}
		}
		sql, toks = sql[:t.at], toks[:i]
		break
	}
	if len(toks) == 0 {
		return "", errors.New("it has no statement")
	}
	if !slices.Contains(first, strings.ToUpper(toks[0].text)) {
		return "", errors.New("mode query runs one SELECT (or WITH, SHOW, DESCRIBE, EXISTS or EXPLAIN); use mode write to insert rows")
	}
	for i, t := range toks {
		if strings.EqualFold(t.text, writesException) {
			return "", fmt.Errorf("it sets %s, on which the rill relies to tell an error from a row: take it out", writesException)
		}
		if isFormat(toks[i:]) {
			return "", errors.New("it has a FORMAT clause: take it out, the rill adds FORMAT JSONEachRow itself (a column named format goes between backticks)")
		}
	}
	return sql, nil
}

// isFormat reports whether toks begins with a FORMAT clause: FORMAT and a
// name, and then the end or SETTINGS. A function format( and a column format
// are none.
func isFormat(toks []token) bool {
	if len(toks) < 2 || toks[0].depth != 0 || !strings.EqualFold(toks[0].text, "FORMAT") || !isWord(toks[1].text[0]) {
		return false
	}
	switch strings.ToUpper(toks[1].text) {
	case "ASC", "ASCENDING", "DESC", "DESCENDING", "SETTINGS": // ORDER BY format DESC
		return false
	}
	return len(toks) == 2 || strings.EqualFold(toks[2].text, "SETTINGS")
}

// paramText is a JSON value as the server reads the value of a parameter:
// in the escaped form of its TabSeparated format.
func paramText(raw json.RawMessage) (string, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return `\N`, nil
	}
	switch raw[0] {
	case 'n':
		return `\N`, nil
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return "", errors.New("not a JSON text")
		}
		return escape(s), nil
	case '[':
		// The server reads an array as SQL text, in which each element is
		// already quoted and escaped: escaping the whole again breaks a quote.
		return arrayText(raw)
	case '{':
		return "", errors.New("a value is a text, a number, a boolean, null or an array of these, not an object")
	}
	return string(raw), nil
}

// arrayText is a JSON array as SQL writes one.
func arrayText(raw json.RawMessage) (string, error) {
	var elems []json.RawMessage
	if err := json.Unmarshal(raw, &elems); err != nil {
		return "", errors.New("not a JSON array")
	}
	out := make([]string, len(elems))
	for i, e := range elems {
		e = bytes.TrimSpace(e)
		switch e[0] {
		case 'n':
			out[i] = "NULL"
		case '[':
			var err error
			if out[i], err = arrayText(e); err != nil {
				return "", err
			}
		case '{':
			return "", errors.New("an array holds texts, numbers, booleans, null or arrays, not objects")
		case '"':
			text, err := paramText(e)
			if err != nil {
				return "", err
			}
			out[i] = "'" + text + "'"
		default:
			out[i] = string(e)
		}
	}
	return "[" + strings.Join(out, ",") + "]", nil
}

var escaper = strings.NewReplacer(`\`, `\\`, "\t", `\t`, "\n", `\n`, "\r", `\r`, "\x00", `\0`, "\b", `\b`, "\f", `\f`, `'`, `\'`)

func escape(s string) string { return escaper.Replace(s) }
