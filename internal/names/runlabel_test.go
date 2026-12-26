package names

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"
)

func TestRunLabel(t *testing.T) {
	if LabelValueMaxLength != validation.LabelValueMaxLength {
		t.Fatalf("LabelValueMaxLength %d, apimachinery says %d", LabelValueMaxLength, validation.LabelValueMaxLength)
	}
	if got := RunLabel("r1"); got != "r1" {
		t.Fatalf("RunLabel(r1) = %q", got)
	}
	long := strings.Repeat("a", 62) + "-b"
	if got := RunLabel(long); got != strings.Repeat("a", 62) {
		t.Fatalf("RunLabel(long) = %q", got)
	}
	if errs := validation.IsValidLabelValue(RunLabel(strings.Repeat("x", 100))); len(errs) > 0 {
		t.Fatal(errs)
	}
}
