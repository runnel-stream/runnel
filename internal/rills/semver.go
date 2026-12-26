package rills

import (
	"strconv"
	"strings"
)

// maxVersionLen matches the Rill CRD's limit on a version string.
const maxVersionLen = 64

// Version is a parsed semver tag: v1.2.3 or 1.2.3, with an optional
// pre-release; build metadata is dropped.
type Version struct {
	Major, Minor, Patch uint64
	Pre                 []string // pre-release identifiers; nil for a release
	// Raw is the tag without build metadata, as a Rill version records
	// it (the leading v kept).
	Raw string
}

// ParseVersion parses a tag as a semver version. Tags that are not
// v?MAJOR.MINOR.PATCH[-PRE][+BUILD], or whose version is longer than a
// Rill version may be, are refused.
func ParseVersion(tag string) (Version, bool) {
	s := tag
	if i := strings.IndexByte(s, '+'); i >= 0 {
		if !validIdents(s[i+1:], false) {
			return Version{}, false
		}
		s = s[:i]
	}
	v := Version{Raw: s}
	if len(s) > maxVersionLen {
		return Version{}, false
	}
	s = strings.TrimPrefix(s, "v")
	core, pre, hasPre := strings.Cut(s, "-")
	parts := strings.Split(core, ".")
	if len(parts) != 3 {
		return Version{}, false
	}
	nums := [3]*uint64{&v.Major, &v.Minor, &v.Patch}
	for i, p := range parts {
		if !allDigits(p) {
			return Version{}, false
		}
		n, err := strconv.ParseUint(p, 10, 64)
		if err != nil {
			return Version{}, false
		}
		*nums[i] = n
	}
	if hasPre {
		if !validIdents(pre, true) {
			return Version{}, false
		}
		v.Pre = strings.Split(pre, ".")
	}
	return v, true
}

// Less reports whether v has lower precedence than o (semver 2.0.0 §11).
func (v Version) Less(o Version) bool {
	if v.Major != o.Major {
		return v.Major < o.Major
	}
	if v.Minor != o.Minor {
		return v.Minor < o.Minor
	}
	if v.Patch != o.Patch {
		return v.Patch < o.Patch
	}
	switch {
	case len(v.Pre) == 0:
		return false // a release is not below anything of its core
	case len(o.Pre) == 0:
		return true
	}
	for i := 0; i < len(v.Pre) && i < len(o.Pre); i++ {
		a, b := v.Pre[i], o.Pre[i]
		if a == b {
			continue
		}
		an, bn := allDigits(a), allDigits(b)
		switch {
		case an && bn:
			if len(a) != len(b) { // no leading zeros compared: longer is bigger
				return len(a) < len(b)
			}
			return a < b
		case an:
			return true // numeric identifiers sort below alphanumeric
		case bn:
			return false
		}
		return a < b
	}
	return len(v.Pre) < len(o.Pre)
}

// validIdents reports whether s is dot-separated non-empty identifiers of
// [0-9A-Za-z-]; for a pre-release, numeric identifiers have no leading
// zero.
func validIdents(s string, pre bool) bool {
	if s == "" {
		return false
	}
	for _, id := range strings.Split(s, ".") {
		if id == "" {
			return false
		}
		for _, c := range id {
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '-') {
				return false
			}
		}
		if pre && len(id) > 1 && id[0] == '0' && allDigits(id) {
			return false
		}
	}
	return true
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
