// Package placement reads and writes the placement of Runnel's own pods
// (console, operator, coordinator and each environment's applier) as given
// on the command line of `runnel install` and of the console: repeatable
// node selector terms "key=value" and tolerations "key=value:Effect" or
// "key:Effect". It is a leaf: core/v1, apimachinery's validation and the
// standard library only, so the runnel CLI stays light.
package placement

import (
	"flag"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// The console's flags that place each environment's applier.
const (
	ApplierSelectorFlag   = "applier-node-selector"
	ApplierTolerationFlag = "applier-toleration"
)

// ParseNodeSelector reads node selector terms "key=value": key a label
// key, value a label value (may be empty), no key twice. No terms is a nil
// map. An error names the term.
func ParseNodeSelector(terms []string) (map[string]string, error) {
	if len(terms) == 0 {
		return nil, nil
	}
	sel := make(map[string]string, len(terms))
	for _, s := range terms {
		k, v, ok := strings.Cut(s, "=")
		if !ok {
			return nil, fmt.Errorf("%q: want key=value", s)
		}
		if err := checkLabel(k, v); err != nil {
			return nil, fmt.Errorf("%q: %v", s, err)
		}
		if _, dup := sel[k]; dup {
			return nil, fmt.Errorf("%q: key %s given twice", s, k)
		}
		sel[k] = v
	}
	return sel, nil
}

// ParseTolerations reads tolerations "key=value:Effect" (operator Equal)
// or "key:Effect" (operator Exists), Effect one of NoSchedule,
// PreferNoSchedule and NoExecute, none twice. None is nil. An error names
// the toleration.
func ParseTolerations(specs []string) ([]corev1.Toleration, error) {
	var out []corev1.Toleration
	for _, s := range specs {
		i := strings.LastIndex(s, ":")
		if i < 0 {
			return nil, fmt.Errorf("%q: want key=value:Effect or key:Effect", s)
		}
		kv, effect := s[:i], corev1.TaintEffect(s[i+1:])
		switch effect {
		case corev1.TaintEffectNoSchedule, corev1.TaintEffectPreferNoSchedule, corev1.TaintEffectNoExecute:
		default:
			return nil, fmt.Errorf("%q: effect %q: give NoSchedule, PreferNoSchedule or NoExecute", s, string(effect))
		}
		t := corev1.Toleration{Effect: effect, Operator: corev1.TolerationOpExists}
		k, v, eq := strings.Cut(kv, "=")
		if eq {
			t.Operator, t.Value = corev1.TolerationOpEqual, v
		}
		t.Key = k
		if err := checkLabel(k, v); err != nil {
			return nil, fmt.Errorf("%q: %v", s, err)
		}
		if slices.Contains(out, t) {
			return nil, fmt.Errorf("%q: given twice", s)
		}
		out = append(out, t)
	}
	return out, nil
}

// FormatToleration is the string ParseTolerations reads back as t.
func FormatToleration(t corev1.Toleration) string {
	if t.Operator == corev1.TolerationOpExists {
		return t.Key + ":" + string(t.Effect)
	}
	return t.Key + "=" + t.Value + ":" + string(t.Effect)
}

// Args are the command-line arguments that give sel (sorted by key) and
// tols (in order) to the flags named selectorFlag and tolerationFlag, in
// canonical form. Nothing for nothing.
func Args(selectorFlag, tolerationFlag string, sel map[string]string, tols []corev1.Toleration) []string {
	var out []string
	for _, k := range slices.Sorted(func(yield func(string) bool) {
		for k := range sel {
			if !yield(k) {
				return
			}
		}
	}) {
		out = append(out, "--"+selectorFlag+"="+k+"="+sel[k])
	}
	for _, t := range tols {
		out = append(out, "--"+tolerationFlag+"="+FormatToleration(t))
	}
	return out
}

// Flags are a repeatable node selector flag and toleration flag of one
// flag set.
type Flags struct {
	selectorFlag, tolerationFlag string
	selector, tolerations        StringsFlag
}

// AddFlags defines the flags selectorFlag and tolerationFlag on fs; what
// names the pods they place, for the usage.
func AddFlags(fs *flag.FlagSet, selectorFlag, tolerationFlag, what string) *Flags {
	f := &Flags{selectorFlag: selectorFlag, tolerationFlag: tolerationFlag}
	fs.Var(&f.selector, selectorFlag, "key=value: a node selector of "+what+"; repeatable")
	fs.Var(&f.tolerations, tolerationFlag, "key=value:Effect or key:Effect: a toleration of "+what+"; repeatable")
	return f
}

// Parse reads the flags' values once fs is parsed. An error names the flag
// and the value.
func (f *Flags) Parse() (map[string]string, []corev1.Toleration, error) {
	sel, err := ParseNodeSelector(f.selector)
	if err != nil {
		return nil, nil, fmt.Errorf("--%s %w", f.selectorFlag, err)
	}
	tols, err := ParseTolerations(f.tolerations)
	if err != nil {
		return nil, nil, fmt.Errorf("--%s %w", f.tolerationFlag, err)
	}
	return sel, tols, nil
}

func checkLabel(k, v string) error {
	if errs := validation.IsQualifiedName(k); len(errs) > 0 {
		return fmt.Errorf("key %q: %s", k, strings.Join(errs, "; "))
	}
	if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
		return fmt.Errorf("value %q: %s", v, strings.Join(errs, "; "))
	}
	return nil
}

// StringsFlag is a repeatable string flag.
type StringsFlag []string

func (l *StringsFlag) String() string { return strings.Join(*l, ",") }

// Set adds v.
func (l *StringsFlag) Set(v string) error {
	*l = append(*l, v)
	return nil
}
