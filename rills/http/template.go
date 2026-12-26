package main

import (
	"net/url"
	"strings"
)

// dotSegment reports whether the escaped URL path p has a segment "." or
// "..", as written or percent-encoded, which would move up the path.
func dotSegment(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		if u, err := url.PathUnescape(seg); err == nil {
			seg = u
		}
		if seg == "." || seg == ".." {
			return true
		}
	}
	return false
}

// templatePath is the path part of a URL template: after scheme://host,
// before '?'.
func templatePath(s string) string {
	if i := strings.Index(s, "://"); i >= 0 {
		s = s[i+3:]
		if j := strings.IndexByte(s, '/'); j >= 0 {
			s = s[j:]
		} else {
			s = ""
		}
	}
	if i := strings.IndexByte(s, '?'); i >= 0 {
		s = s[:i]
	}
	return s
}
