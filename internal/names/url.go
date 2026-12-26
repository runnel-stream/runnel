package names

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// NoURLInBundle is why a Notifier holding a URL is refused, by the console
// before it writes the Bundle and by the applier before it applies one: a
// webhook URL's secret is often its path, so it may live only in a Secret.
const NoURLInBundle = "a webhook URL goes in a Secret set in the console, never in the Bundle"

// TooDeep is why a Notifier nested deeper than MaxScanDepth is refused: no
// Notifier is anywhere near that deep, and the scan stays bounded.
const TooDeep = "nested deeper than 32 levels; a Notifier is never that deep"

// MaxScanDepth is how deep URLRefusal looks: a value whose maps and lists
// nest deeper (the root container is level 1) is refused as TooDeep.
const MaxScanDepth = 32

// maxPathBytes caps the path a refusal names (keys can be long); a longer
// one is cut and ends with "…".
const maxPathBytes = 256

// plainKey is a map key written after a dot in a path; any other is
// written as ["key"].
var plainKey = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// segment is one step of a path: a map key, or a list index when isIndex.
type segment struct {
	key     string
	index   int
	isIndex bool
}

// URLRefusal is "" when v (a decoded JSON value) holds no string
// containing "://", a map key included, and nests at most MaxScanDepth
// deep; otherwise the refusal: "<path>: "+NoURLInBundle (a path such as
// spec.pipelines[1] or metadata.annotations["note"]; for a key holding
// "://", its map's path) or "<path>: "+TooDeep (the path of the first
// container too deep). The path never quotes the string found and is cut
// at maxPathBytes. Keys are searched in sorted order, so the answer is
// stable. The walk allocates nothing per level on the way down: the path
// is built once, on the way back up, from at most MaxScanDepth segments.
func URLRefusal(v any) string {
	segs, why := scan(v, 1)
	if why == "" {
		return ""
	}
	slices.Reverse(segs)
	if p := joinPath(segs); p != "" {
		return p + ": " + why
	}
	return why
}

// scan walks v, a container at level when it is one. It returns the
// refusal and the path segments to it, innermost first.
func scan(v any, level int) ([]segment, string) {
	switch v := v.(type) {
	case string:
		if strings.Contains(v, "://") {
			return nil, NoURLInBundle
		}
	case map[string]any:
		if level > MaxScanDepth {
			return nil, TooDeep
		}
		for k := range v {
			if strings.Contains(k, "://") {
				return nil, NoURLInBundle
			}
		}
		if len(v) == 1 {
			for k, x := range v {
				if segs, why := scan(x, level+1); why != "" {
					return append(segs, segment{key: k}), why
				}
			}
			return nil, ""
		}
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			if segs, why := scan(v[k], level+1); why != "" {
				return append(segs, segment{key: k}), why
			}
		}
	case []any:
		if level > MaxScanDepth {
			return nil, TooDeep
		}
		for i, x := range v {
			if segs, why := scan(x, level+1); why != "" {
				return append(segs, segment{index: i, isIndex: true}), why
			}
		}
	}
	return nil, ""
}

// joinPath writes segs as a path, cut at maxPathBytes (on a rune
// boundary) with "…".
func joinPath(segs []segment) string {
	var b strings.Builder
	for _, s := range segs {
		switch {
		case s.isIndex:
			b.WriteString("[" + strconv.Itoa(s.index) + "]")
		case plainKey.MatchString(s.key):
			if b.Len() > 0 {
				b.WriteByte('.')
			}
			b.WriteString(s.key)
		default:
			b.WriteString("[" + strconv.Quote(s.key) + "]")
		}
		if b.Len() > maxPathBytes {
			break
		}
	}
	p := b.String()
	if len(p) <= maxPathBytes {
		return p
	}
	p = p[:maxPathBytes]
	for len(p) > 0 && !utf8.ValidString(p) {
		p = p[:len(p)-1]
	}
	return p + "…"
}
