// Package imagemirror is the --image-mirror flag of the operator and of
// `runnel install`: the images under one registry path that node pods pull
// from another instead.
package imagemirror

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

// Mirror says that the images under From are pulled from To. Both are a
// registry host with an optional path, without scheme, tag or digest.
type Mirror struct{ From, To string }

// Mirrors are the mirrors of an operator, no two with the same From.
type Mirrors []Mirror

// pathRE is a registry host, an optional port and repository path
// components, in lower case.
var pathRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?(:[0-9]{1,5})?(/[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*)*$`)

// Parse parses the values of --image-mirror, each FROM=TO.
func Parse(values []string) (Mirrors, error) {
	var out Mirrors
	for _, v := range values {
		from, to, ok := strings.Cut(v, "=")
		if !ok {
			return nil, fmt.Errorf("--image-mirror %q is not FROM=TO", v)
		}
		for _, side := range []struct{ name, path string }{{"FROM", from}, {"TO", to}} {
			if err := checkPath(side.path); err != nil {
				return nil, fmt.Errorf("--image-mirror %q: %s %w", v, side.name, err)
			}
		}
		if from == to {
			return nil, fmt.Errorf("--image-mirror %q: FROM and TO are the same", v)
		}
		if slices.ContainsFunc(out, func(m Mirror) bool { return m.From == from }) {
			return nil, fmt.Errorf("--image-mirror %q: %s is given twice", v, from)
		}
		out = append(out, Mirror{From: from, To: to})
	}
	return out, nil
}

// checkPath checks one side of a mirror. The host must be spelled out: a
// first segment that is no host would mean a path on Docker Hub.
func checkPath(p string) error {
	host, path, _ := strings.Cut(p, "/")
	switch {
	case p == "":
		return errors.New("is empty")
	case strings.ContainsFunc(p, unicode.IsSpace):
		return errors.New("has whitespace")
	case strings.Contains(p, "://"):
		return errors.New("has a scheme: give the registry's host and path alone")
	case strings.HasSuffix(p, "/"):
		return errors.New("has a trailing slash")
	case strings.Contains(p, "@"):
		return errors.New("has a digest: give the path before the image's tag or digest")
	case strings.Contains(path, ":"):
		return errors.New("has a tag: give the path before the image's tag or digest")
	case !pathRE.MatchString(p):
		return errors.New("is not a registry path (such as ghcr.io/team, in lower case)")
	case !strings.ContainsAny(host, ".:") && host != "localhost":
		return errors.New("does not start with a registry host (such as ghcr.io)")
	}
	return nil
}

// Rewrite is where ref is pulled from: ref with the longest From it is
// under replaced by its To, the rest, tag and digest included, unchanged.
// It is false, and ref returned as it is, when no mirror covers ref. The
// result is not rewritten again.
func (ms Mirrors) Rewrite(ref string) (string, bool) {
	var best Mirror
	for _, m := range ms {
		if len(m.From) > len(best.From) && m.covers(ref) {
			best = m
		}
	}
	if best.From == "" {
		return ref, false
	}
	return best.To + ref[len(best.From):], true
}

// covers reports whether ref is under m.From: From ends at a slash of ref
// or, when From has a path and so may be a whole repository, at ref's tag,
// digest or end. After a bare host a colon starts a port, another host.
func (m Mirror) covers(ref string) bool {
	rest, ok := strings.CutPrefix(ref, m.From)
	if !ok {
		return false
	}
	if strings.HasPrefix(rest, "/") {
		return true
	}
	return strings.Contains(m.From, "/") && (rest == "" || rest[0] == ':' || rest[0] == '@')
}
