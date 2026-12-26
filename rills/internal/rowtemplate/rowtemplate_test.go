package rowtemplate

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func row(t *testing.T, s string) any {
	t.Helper()
	v, err := ParseRow([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestRender(t *testing.T) {
	r := row(t, `{"a":{"b":[1.50,"x&y"]},"n":null,"ok":true,"big":12345678901234567890}`)
	for in, want := range map[string]string{
		"plain": "plain", "{{a.b.0}}/{{ a.b.1 }}": "1.50/x&y", "[{{n}}]": "[]", "{{ok}}": "true",
		"{{big}}": "12345678901234567890", "{{a}}": `{"b":[1.50,"x&y"]}`,
	} {
		tm, err := Parse(in)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := tm.Render(r, nil); err != nil || got != want {
			t.Errorf("%s: %q, %v, want %q", in, got, err, want)
		}
	}
	tm, _ := Parse("<{{a.b.1}}> {{nope.x}}")
	if _, err := tm.Render(r, nil); err == nil || !strings.Contains(err.Error(), "{{nope.x}}") {
		t.Errorf("a missing field: %v", err)
	}
	if got := tm.Roots(); !slices.Equal(got, []string{"a", "nope"}) || tm.Fixed() {
		t.Errorf("roots %v", got)
	}
	for _, bad := range []string{"{{a", "{{}}", "{{a..b}}"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
}

// RenderMax gives the whole text or none, and does not escape a value that
// is too long already.
func TestRenderMax(t *testing.T) {
	r := row(t, `{"a":"''\u0027","n":null}`)
	esc := func(s string) string {
		if len(s) > 5 {
			t.Errorf("escaped %q", s)
		}
		return strings.ReplaceAll(s, "'", "&#39;")
	}
	for _, c := range []struct {
		in    string
		limit int
		want  string // "": too long
	}{
		{"x{{a}}", 16, "x&#39;&#39;&#39;"}, {"x{{a}}", 15, ""}, {"{{a}}{{a}}", 29, ""}, {"abc", 3, "abc"}, {"abc", 2, ""}, {"{{a}}", 2, ""}, {"-{{n}}", 1, "-"},
	} {
		tm, err := Parse(c.in)
		if err != nil {
			t.Fatal(err)
		}
		got, err := tm.RenderMax(r, esc, c.limit)
		if got != c.want || (c.want == "") != errors.Is(err, ErrTooLong) {
			t.Errorf("%s, %d: %q, %v", c.in, c.limit, got, err)
		}
	}
	tm, _ := Parse("{{a}}")
	long := strings.Repeat("'", 100)
	if _, err := tm.RenderMax(map[string]any{"a": long}, esc, 99); !errors.Is(err, ErrTooLong) {
		t.Error(err)
	}
}

// An error shows the start of a long template only.
func TestParseErrorsAreShort(t *testing.T) {
	long := strings.Repeat("é", 60) + "SECRET" + strings.Repeat("x", 5000)
	for _, bad := range []string{"{{" + long, "a {{}}" + strings.Repeat("é", 60) + "SECRET", "{{" + long + "..b}}"} {
		_, err := Parse(bad)
		if err == nil || len(err.Error()) > 400 || strings.Contains(err.Error(), "SECRET") || !strings.Contains(err.Error(), "é\"…") {
			t.Errorf("%v", err)
		}
	}
}

// Only values are escaped, and only in the strings escapeFor chooses.
func TestJSONEscapes(t *testing.T) {
	up := func(o map[string]any, k string) Escaper {
		if o["type"] == "loud" && k == "text" {
			return strings.ToUpper
		}
		return nil
	}
	j, err := ParseJSON([]byte(`[{"type":"loud","text":"v {{v}}","id":"{{v}}"},{"type":"soft","text":"{{v}}","n":1.0},"{{w}}"]`), up)
	if err != nil {
		t.Fatal(err)
	}
	got, err := j.Render(row(t, `{"v":"a<b","w":"w"}`))
	want := `[{"id":"a<b","text":"v A<B","type":"loud"},{"n":1.0,"text":"a<b","type":"soft"},"w"]`
	if err != nil || string(got) != want {
		t.Errorf("%s, %v\nwant %s", got, err, want)
	}
	if j.Fixed() || !slices.Contains(j.Roots(), "w") {
		t.Errorf("roots %v", j.Roots())
	}
}
