package api

// Schedules: the checks of a Schedule written to the Bundle, its place in
// the environment view, and the preview of a cron's next fire times. The
// cron and time zone go through package schedule, as the operator reads
// them, so the console refuses exactly what the operator would.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/schedule"
)

const (
	// maxPreviewBody caps the body of POST /api/schedules/preview.
	maxPreviewBody = 4 << 10
	// previewTimes is how many fire times the preview answers.
	previewTimes = 5
)

// errParamsNotObject is the message for params that are not a JSON
// object, as a direct start says it.
var errParamsNotObject = errors.New("params must be a JSON object")

// checkScheduleObject checks a Schedule of the Bundle as the operator and
// a direct start would: spec.cron and spec.timeZone through
// schedule.Parse (its message), and spec.params, when present, a JSON
// object within the params limits (params.CheckParamsShape). The rest is
// left to the API server.
func checkScheduleObject(obj map[string]any, now time.Time) error {
	spec, ok := obj["spec"].(map[string]any)
	if !ok {
		return errors.New("spec must be an object with a cron and a pipelineRef")
	}
	cron, ok := spec["cron"].(string)
	if _, present := spec["cron"]; present && !ok {
		return errors.New("spec.cron must be a string")
	}
	tz, ok := spec["timeZone"].(string)
	if v, present := spec["timeZone"]; present && v != nil && !ok {
		return errors.New("spec.timeZone must be a string")
	}
	if _, err := schedule.Parse(cron, tz, now); err != nil {
		return err
	}
	p, present := spec["params"]
	if !present || p == nil {
		return nil
	}
	if _, ok := p.(map[string]any); !ok {
		return errParamsNotObject
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("encode params: %w", err)
	}
	return params.CheckParamsShape(raw)
}

// previewSchedule answers POST /api/schedules/preview: the next
// previewTimes fire times after now of a cron in a time zone, in that
// zone, or 400 with the operator's message.
func (a *api) previewSchedule(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Cron     string `json:"cron"`
		TimeZone string `json:"timeZone"`
	}
	if !decode(w, r, maxPreviewBody, &body) {
		return
	}
	now := a.Now()
	s, err := schedule.Parse(body.Cron, body.TimeZone, now)
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	times := []string{}
	for _, t := range s.Upcoming(now, previewTimes) {
		times = append(times, t.Format(time.RFC3339))
	}
	writeJSON(w, http.StatusOK, map[string][]string{"times": times})
}

// scheduleRun is the last Run a Schedule started.
type scheduleRun struct {
	Name  string `json:"name"`
	Phase string `json:"phase"`
}

// scheduleSkip is the last fire a Schedule skipped.
type scheduleSkip struct {
	Time    string `json:"time"` // RFC 3339
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// scheduleView is a Schedule of the environment view: its spec as the
// API server holds it (defaults filled) and the operator's status.
type scheduleView struct {
	Name             string        `json:"name"`
	Pipeline         string        `json:"pipeline"`
	Cron             string        `json:"cron"`
	TimeZone         string        `json:"timeZone"`
	Suspend          bool          `json:"suspend"`
	Overlap          string        `json:"overlap"`
	Ready            bool          `json:"ready"`
	Message          string        `json:"message"`
	LastScheduleTime string        `json:"lastScheduleTime,omitempty"` // RFC 3339
	NextScheduleTime string        `json:"nextScheduleTime,omitempty"`
	LastRun          *scheduleRun  `json:"lastRun,omitempty"`
	LastSkipped      *scheduleSkip `json:"lastSkipped,omitempty"`
}

// scheduleViews are the views of items, sorted by name; never nil.
func scheduleViews(items []v1alpha1.Schedule) []scheduleView {
	items = slices.Clone(items)
	slices.SortFunc(items, func(x, y v1alpha1.Schedule) int { return strings.Compare(x.Name, y.Name) })
	out := make([]scheduleView, 0, len(items))
	for i := range items {
		s := &items[i]
		sv := scheduleView{Name: s.Name, Pipeline: s.Spec.PipelineRef.Name, Cron: s.Spec.Cron,
			TimeZone: s.Spec.TimeZone, Suspend: s.Spec.Suspend, Overlap: string(s.Spec.Overlap),
			LastScheduleTime: timestamp(s.Status.LastScheduleTime), NextScheduleTime: timestamp(s.Status.NextScheduleTime)}
		if c := meta.FindStatusCondition(s.Status.Conditions, v1alpha1.ConditionReady); c != nil {
			sv.Ready, sv.Message = c.Status == metav1.ConditionTrue, c.Message
		}
		if lr := s.Status.LastRun; lr != nil {
			sv.LastRun = &scheduleRun{Name: lr.Name, Phase: string(lr.Phase)}
		}
		if ls := s.Status.LastSkipped; ls != nil {
			sv.LastSkipped = &scheduleSkip{Time: timestamp(&ls.Time), Reason: ls.Reason, Message: ls.Message}
		}
		out = append(out, sv)
	}
	return out
}
