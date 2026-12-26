package names

import "strings"

// LabelValueMaxLength is the most characters of a label value
// (k8s.io/apimachinery's validation.LabelValueMaxLength; TestRunLabel
// holds them equal).
const LabelValueMaxLength = 63

// RunLabel is a Run's name as the value of LabelRun on its pods and child
// objects: label values are capped at LabelValueMaxLength characters, run
// names are not, so a long name is cut (and its trailing '-' and '.'
// dropped). LabelRunUID is the exact selector. The operator writes it and
// the broker checks a pod's label against it.
func RunLabel(name string) string {
	if len(name) <= LabelValueMaxLength {
		return name
	}
	return strings.TrimRight(name[:LabelValueMaxLength], "-.")
}
