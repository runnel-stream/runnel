package operator

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/internal/names"
)

// Outcome is what the controller does about a node attempt's pod.
type Outcome int

const (
	Running   Outcome = iota // wait
	Done                     // the node is done
	Permanent                // the run fails
	Ignore                   // nothing: a newer attempt owns the node
	Restart                  // start a new attempt under the restart rule
)

func (o Outcome) String() string {
	switch o {
	case Running:
		return "Running"
	case Done:
		return "Done"
	case Permanent:
		return "Permanent"
	case Ignore:
		return "Ignore"
	case Restart:
		return "Restart"
	}
	return fmt.Sprintf("Outcome(%d)", int(o))
}

// Verdict is the judgement of a node attempt's pod.
type Verdict struct {
	Outcome Outcome
	// Counted is whether a Restart counts against maxRestarts.
	Counted bool

	ExitCode int32
	Reason   string
	// Message is short and human-readable.
	Message string
	// FinishedAt is when the node container terminated, else when the last
	// init container did, else zero.
	FinishedAt time.Time
	// Waiting is the kubelet's waiting reason while the pod has not started.
	Waiting string
	// Cause is why the attempt ended, as the restart metric names it
	// (RestartExit, RestartOOM, ...); set when the pod ended or is gone.
	Cause string
	// Detail is, for a Permanent verdict of a shim exit whose reason the
	// shim writes to the termination log (86, 89), that termination
	// message, sanitised: one line of at most maxTerminationDetail bytes.
	Detail string
}

// Reasons Classify sets when the pod gives none.
const (
	ReasonPodGone             = "PodGone"
	ReasonPodDeleted          = "PodDeleted"
	ReasonPodStuckTerminating = "PodStuckTerminating"
	ReasonNotStarted          = "NotStarted"
)

const (
	// stuckTerminating is how long past its deletion timestamp (which
	// includes the grace period) a pod that is still not terminal is taken
	// to be on an unreachable node.
	stuckTerminating = 30 * time.Second
	// maxWaiting caps Verdict.Waiting built from a scheduling message.
	maxWaiting = 256

	reasonEvicted                = "Evicted"
	reasonOOMKilled              = "OOMKilled"
	reasonContainerStatusUnknown = "ContainerStatusUnknown"
	reasonUnknown                = "Unknown"
)

// pullFailures are waiting reasons that become permanent once a pod is
// stuck in them past the pull deadline, counted from the first of them. The
// kubelet alternates the reason of its last try with ImagePullBackOff, so a
// reason a failed pull can end with must be here, or it would restart the
// count. ImageInspectError is left out: the runtime could not say whether
// the image is there, which is its node's trouble and no failed pull.
var pullFailures = []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName", "ErrImageNeverPull",
	"RegistryUnavailable", "SignatureValidationFailed",
	"CreateContainerConfigError", "CreateContainerError"}

// externalReasons are pod status reasons of a pod killed from outside.
var externalReasons = []string{reasonEvicted, "Preempting", "Shutdown", "NodeLost", "NodeAffinity", "UnexpectedAdmissionError", "Terminated"}

// ownLimitEvictions are phrases of the kubelet's eviction messages for a pod
// that exceeded its own limits (ephemeral storage of a container, an
// emptyDir, or the pod as a whole). Such an eviction is the pod's own fault
// and counts. Matched case-insensitively.
var ownLimitEvictions = []string{
	"exceeded its local ephemeral storage limit",
	"exceeds the limit",
	"exceeds the total limit of containers",
	"usage exceeds",
}

// Classify judges the pod of attempt, newest being the node's newest
// attempt. pod nil means the attempt's pod does not exist. A pod waiting in
// an image pull failure after pullBy is permanent; a zero pullBy is no
// deadline.
func Classify(pod *corev1.Pod, attempt, newest int, now, pullBy time.Time) Verdict {
	return classifySaid(pod, attempt, newest, now, pullBy, scaleUp{})
}

// classifySaid is Classify knowing what the autoscaler last said about the
// pod, which only the waiting text of an unscheduled pod tells.
func classifySaid(pod *corev1.Pod, attempt, newest int, now, pullBy time.Time, said scaleUp) Verdict {
	if pod == nil {
		return Verdict{Outcome: Restart, Reason: ReasonPodGone, Message: "pod gone", Cause: RestartDeleted}
	}
	node := nodeStatus(pod)
	t := terminated(node)
	v := Verdict{FinishedAt: finishedAt(pod, node)}
	if t != nil {
		v.ExitCode, v.Reason = t.ExitCode, t.Reason
	}
	switch pod.Status.Phase {
	case corev1.PodSucceeded:
		if !finishedBeforeDeletion(pod, t) {
			return deleted(v)
		}
		v.Outcome = Done
		return v
	case corev1.PodFailed:
		return classifyFailed(pod, t, attempt, newest, v)
	}
	return classifyActive(pod, node, now, pullBy, said, v)
}

// classifyActive judges a pod that is not terminal: Pending, Running or
// Unknown (node unreachable).
func classifyActive(pod *corev1.Pod, node *corev1.ContainerStatus, now, pullBy time.Time, said scaleUp, v Verdict) Verdict {
	v.Outcome = Running
	if dt := pod.DeletionTimestamp; dt != nil && now.Sub(dt.Time) > stuckTerminating {
		v.Outcome, v.Counted = Restart, false
		v.Reason = ReasonPodStuckTerminating
		v.Message = "pod stuck terminating"
		v.Cause = RestartDeleted
		return v
	}
	if unscheduled(pod) {
		// Never a failure, however long: a classed node's pool may be
		// scaling up from zero (a cold start), so it says so.
		scheduled := condition(pod, corev1.PodScheduled)
		v.Waiting = truncate(waitingForNode(pod.Labels[names.LabelNodeClass],
			describeAs(scheduled.Reason, scheduled.Message), said), maxWaiting)
		return v
	}
	c := firstWaiting(pod, node)
	if c == nil {
		return v
	}
	v.Waiting = c.State.Waiting.Reason
	if pullFailing(pod) && !pullBy.IsZero() && now.After(pullBy) {
		v.Outcome = Permanent
		v.Reason = v.Waiting
		v.Message = fmt.Sprintf("image %s%s: %s", c.Image, mirrorNote(pod, c), v.Waiting)
	}
	return v
}

// mirrorNote says what c's image is a mirror of, when c is the node's
// container and its image was rewritten; else it is empty.
func mirrorNote(pod *corev1.Pod, c *corev1.ContainerStatus) string {
	of := pod.Annotations[names.AnnotationMirrorOf]
	if of == "" || c.Name != names.NodeContainer {
		return ""
	}
	return " (mirror of " + of + ")"
}

// pullFailing reports whether pod, scheduled and not being deleted, waits
// in an image pull failure.
func pullFailing(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil ||
		pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return false
	}
	if sc := condition(pod, corev1.PodScheduled); sc == nil || sc.Status != corev1.ConditionTrue {
		return false
	}
	c := firstWaiting(pod, nodeStatus(pod))
	return c != nil && slices.Contains(pullFailures, c.State.Waiting.Reason)
}

// pullFailingSince is the PullFailingSince of an attempt whose pod is seen
// at now, since being the one recorded: kept while the pull keeps failing,
// now (in whole seconds, as it is stored) when it starts to, nil when it
// does not. The time is the pod's, not one container's: when the shim's
// image fails and then the node's does, with no pass in between that saw
// neither fail, the node's image has only what is left of the deadline.
// That is accepted.
func pullFailingSince(since *metav1.Time, pod *corev1.Pod, now time.Time) *metav1.Time {
	switch {
	case !pullFailing(pod):
		return nil
	case since != nil:
		return since
	}
	return timePtr(ceilSecond(now))
}

// pullBy is when a pull failing since then is given up on, zero (never)
// when it is not failing.
func pullBy(since *metav1.Time, deadline time.Duration) time.Time {
	if since == nil {
		return time.Time{}
	}
	return since.Add(deadline)
}

// lostWithNode reports whether the kubelet says it does not know how the
// container ended: ContainerStatusUnknown (the kubelet lost track of it, as
// when its pod's node went away) or Unknown (the container runtime could
// not say, as when the kubelet restarts after its machine died and came
// back before its pods were evicted: within seconds, or within the pods'
// toleration of an unreachable node). Such an ending
// is the node's, not the program's, and its exit code is not one the
// program or the shim chose. A program that itself exits non-zero is
// reported with reason Error (or OOMKilled), never these.
func lostWithNode(t *corev1.ContainerStateTerminated) bool {
	return t.Reason == reasonContainerStatusUnknown || t.Reason == reasonUnknown
}

// classifyFailed judges a Failed pod. The order of the rules matters: an
// ending the kubelet could not account for (lostWithNode) is decided
// before any rule that reads the node container's exit code, the shim's
// stop (91) and its permanent exits (86, 89, 90) included, because that
// code is not the shim's: a stop or a permanent verdict must come from the
// shim, so such a container is lost with its node, uncounted.
func classifyFailed(pod *corev1.Pod, t *corev1.ContainerStateTerminated, attempt, newest int, v Verdict) Verdict {
	v.Outcome = Restart
	if t != nil && t.ExitCode == names.ExitTerminated && !lostWithNode(t) {
		v.Message = fmt.Sprintf("exit %d", t.ExitCode)
		v.Cause = RestartStop
		return v
	}
	if !finishedBeforeDeletion(pod, t) {
		return deleted(v)
	}
	if reason := pod.Status.Reason; slices.Contains(externalReasons, reason) {
		v.Reason, v.Message = reason, describe(reason, pod.Status.Message)
		v.Counted = reason == reasonEvicted && ownLimit(pod.Status.Message)
		v.Cause = RestartDeleted
		return v
	}
	if c := condition(pod, corev1.DisruptionTarget); c != nil && c.Status == corev1.ConditionTrue {
		v.Reason, v.Message = c.Reason, describe("disrupted", c.Message)
		v.Cause = RestartDeleted
		return v
	}
	if t == nil {
		if init := failedInit(pod); init != nil {
			it := init.State.Terminated
			v.ExitCode, v.Reason = it.ExitCode, it.Reason
			if lostWithNode(it) {
				// The node died during init: lost with it, as a node
				// container would be (below).
				v.Message = fmt.Sprintf("init container %s lost with its node", init.Name)
				v.Cause = RestartDeleted
				return v
			}
			v.Message = fmt.Sprintf("init container %s: %s", init.Name, describeExit(it))
			// It failed on its own (the deletion timestamp, the external
			// reasons and a disruption are handled above; any other status
			// reason is taken as external too): it counts, so a shim
			// install that keeps failing ends under maxRestarts.
			v.Counted = pod.Status.Reason == ""
			v.Cause = RestartInit
		} else {
			v.Reason, v.Message = ReasonNotStarted, "node container never ran"
			v.Cause = RestartDeleted
		}
		return v
	}
	if lostWithNode(t) {
		v.Message = "container lost with its node"
		v.Cause = RestartDeleted
		return v
	}

	v.Message = fmt.Sprintf("exit %d", t.ExitCode)
	v.Cause = RestartExit
	if t.Reason == reasonOOMKilled {
		v.Message = t.Reason
		v.Cause = RestartOOM
	}
	switch t.ExitCode {
	case names.ExitNonDeterministic, names.ExitFatal:
		v.Outcome = Permanent
	case names.ExitSuperseded:
		v.Outcome = Permanent
		if attempt < newest {
			v.Outcome = Ignore
		}
	default:
		v.Counted = true
	}
	if v.Outcome == Permanent && (t.ExitCode == names.ExitNonDeterministic || t.ExitCode == names.ExitFatal) {
		// Only the exits whose message the shim writes (it empties the
		// file at start and rewrites it at its end): for any other, what
		// the file holds is the node's program's, not the shim's reason.
		v.Detail = sanitiseTermination(t.Message)
	}
	return v
}

// maxTerminationDetail bounds what of a termination message a failure
// message carries: 1024 bytes, enough for a final loss's message (its
// facts, offsets, epochs and trim point, come first, then the stream and
// node names, each at most 63 bytes, and the error chain), a quarter of
// the shim's own cut (4096), and small enough for Run.status, which
// carries it in the node's and the run's message.
const maxTerminationDetail = 1024

// sanitiseTermination makes msg, a termination message the container
// wrote (anything at all), fit a status message: valid UTF-8, every run of
// whitespace and control characters one space, trimmed, cut to
// maxTerminationDetail bytes at a rune boundary.
func sanitiseTermination(msg string) string {
	if len(msg) > 4*maxTerminationDetail {
		msg = msg[:4*maxTerminationDetail] // plenty: the rest would be cut anyway
	}
	var b strings.Builder
	space := false
	for _, r := range strings.ToValidUTF8(msg, "\uFFFD") {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			space = b.Len() > 0
			continue
		}
		if space {
			b.WriteByte(' ')
			space = false
		}
		b.WriteRune(r)
	}
	return truncate(b.String(), maxTerminationDetail)
}

func deleted(v Verdict) Verdict {
	v.Outcome, v.Counted = Restart, false
	v.Reason, v.Message = ReasonPodDeleted, "pod deleted"
	v.Cause = RestartDeleted
	return v
}

// finishedBeforeDeletion reports whether the pod has no deletion
// timestamp, or its node container finished before deletion was requested
// (the deletion timestamp minus the grace period): it ended by itself. An
// unknown (zero) finish time is not before.
func finishedBeforeDeletion(pod *corev1.Pod, t *corev1.ContainerStateTerminated) bool {
	dt := pod.DeletionTimestamp
	if dt == nil {
		return true
	}
	requested := dt.Time
	if g := pod.DeletionGracePeriodSeconds; g != nil {
		requested = requested.Add(-time.Duration(*g) * time.Second)
	}
	return t != nil && !t.FinishedAt.IsZero() && t.FinishedAt.Time.Before(requested)
}

func ownLimit(message string) bool {
	message = strings.ToLower(message)
	return slices.ContainsFunc(ownLimitEvictions, func(phrase string) bool { return strings.Contains(message, phrase) })
}

func describeExit(t *corev1.ContainerStateTerminated) string {
	if t.Reason == "" {
		return fmt.Sprintf("exit %d", t.ExitCode)
	}
	return fmt.Sprintf("%s, exit %d", t.Reason, t.ExitCode)
}

// describeAs is "<what>: <message>", or "<what>" without a message.
func describeAs(what, message string) string {
	if message == "" {
		return what
	}
	return what + ": " + message
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}

// describe is "<what>: <message>", or just "<what>" without a message, with
// what in lower case.
func describe(what, message string) string {
	return describeAs(strings.ToLower(what), message)
}

func nodeStatus(pod *corev1.Pod) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == names.NodeContainer {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

func terminated(c *corev1.ContainerStatus) *corev1.ContainerStateTerminated {
	if c == nil {
		return nil
	}
	return c.State.Terminated
}

// firstWaiting is the first waiting init container, else the node container
// if it is waiting.
func firstWaiting(pod *corev1.Pod, node *corev1.ContainerStatus) *corev1.ContainerStatus {
	for i := range pod.Status.InitContainerStatuses {
		if c := &pod.Status.InitContainerStatuses[i]; c.State.Waiting != nil {
			return c
		}
	}
	if node != nil && node.State.Waiting != nil {
		return node
	}
	return nil
}

func failedInit(pod *corev1.Pod) *corev1.ContainerStatus {
	for i := range pod.Status.InitContainerStatuses {
		c := &pod.Status.InitContainerStatuses[i]
		if t := c.State.Terminated; t != nil && t.ExitCode != 0 {
			return c
		}
	}
	return nil
}

func condition(pod *corev1.Pod, typ corev1.PodConditionType) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if c := &pod.Status.Conditions[i]; c.Type == typ {
			return c
		}
	}
	return nil
}

func finishedAt(pod *corev1.Pod, node *corev1.ContainerStatus) time.Time {
	if t := terminated(node); t != nil {
		return t.FinishedAt.Time
	}
	var latest time.Time
	for _, c := range pod.Status.InitContainerStatuses {
		if t := c.State.Terminated; t != nil && t.FinishedAt.After(latest) {
			latest = t.FinishedAt.Time
		}
	}
	return latest
}
