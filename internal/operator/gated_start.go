package operator

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
)

const (
	// defaultStartCheck is a gatedStarter's every when zero.
	defaultStartCheck = 10 * time.Second
	// gateNoticeEvery is how often the reason a gated controller does not
	// run is logged again while it stays the same.
	gateNoticeEvery = time.Minute
	// gateCheckTimeout bounds one check.
	gateCheckTimeout = 10 * time.Second
)

// gatedStarter is the leader-elected Runnable that runs a controller of
// one of the operator's later kinds (Queues, Schedules) once that kind is
// servable, or another Runnable (the cost meter) once what it reads is.
// Until then (no CRD, or an operator whose ClusterRole lacks the kind:
// deploy/base not applied yet) the controller is not built, so the
// manager's cache has no informer of the kind: readiness and the Run
// controller do not wait on it, and nothing fails. The reason is logged at
// the first check and then once a minute; the check is repeated every
// every. Once it passes, the controller is built and started here, not by
// the manager: should its start fail (its caches do not sync within the
// cache sync timeout, e.g. the rights were revoked meanwhile), the error is
// logged, the kind's informer removed from the cache (so readiness does not
// wait on it), and the checks resume. Once started, a later loss of the
// rights leaves the informer retrying and logging; the manager is not
// stopped.
type gatedStarter struct {
	mgr ctrl.Manager
	// name is the kind's lower-case name, "queue" or "schedule": the logs
	// read "<name>s are servable: the <name> controller starts" (the queue's
	// controller is "the queue dispatcher").
	name string
	// controller, when set, names the controller in the logs instead
	// ("the delivery controller"); empty means "the <name> controller".
	controller string
	// logName is the controller's name in the logs' controller key; empty
	// means name.
	logName string
	// list makes an empty list of the kind, for the check.
	list func() client.ObjectList
	// obj is an object of the kind, whose informer is removed after a
	// failed start; nil removes none (a controller whose informers belong
	// to other controllers).
	obj client.Object
	// build builds the controller, unregistered with mgr.
	build func(ctrl.Manager) (controller.Controller, error)
	// alsoRemove are further informers removed after a failed start,
	// besides obj's.
	alsoRemove []client.Object
	// start, when set, is run instead of a controller from build: a
	// Runnable that is not a controller, gated all the same.
	start func(context.Context) error
	// servableLine, when set, is what the log says once the check passes,
	// before ": <what> starts"; empty means "<name>s are servable".
	servableLine string
	// every is how often the check is repeated; zero means 10 s.
	every time.Duration
	// servable replaces check: in tests, and for a starter gated on more
	// than one kind's list (the cost meter); nil means check.
	servable func(context.Context) string
	// failed counts the starts of the controller that failed.
	failed atomic.Int64
}

// NeedLeaderElection: the controller runs on the leader only, like the
// manager's controllers.
func (s *gatedStarter) NeedLeaderElection() bool { return true }

// kind is the kind's name as written: "Queue".
func (s *gatedStarter) kind() string { return strings.ToUpper(s.name[:1]) + s.name[1:] }

// what names the controller in the logs.
func (s *gatedStarter) what() string {
	if s.controller != "" {
		return s.controller
	}
	if s.name == queueControllerName {
		return "the queue dispatcher"
	}
	return "the " + s.name + " controller"
}

// idle says, in the logs, what does not happen while the controller does
// not run.
func (s *gatedStarter) idle() string {
	if s.controller != "" {
		// Not "<name>s are not served": the kind's own controller says that.
		return s.controller + " does not run"
	}
	if s.name == queueControllerName {
		return "queues are not dispatched"
	}
	return s.name + "s are not served"
}

// Start checks, starts and runs the controller until ctx ends; it returns
// nil then.
func (s *gatedStarter) Start(ctx context.Context) error {
	logName := s.logName
	if logName == "" {
		logName = s.name
	}
	logger := s.mgr.GetLogger().WithValues("controller", logName)
	every := s.every
	if every == 0 {
		every = defaultStartCheck
	}
	var lastWhy string
	var lastNotice time.Time
	servable := s.servable
	if servable == nil {
		servable = s.check
	}
	for {
		why := servable(ctx)
		switch {
		case ctx.Err() != nil:
			return nil
		case why == "":
			logger.Info(s.servableText() + ": " + s.what() + " starts")
			err := s.run(ctx)
			if ctx.Err() != nil {
				return nil
			}
			s.failed.Add(1)
			logger.Error(err, s.what()+" did not start; it starts again once "+s.servableText())
			if s.obj != nil {
				if rerr := s.mgr.GetCache().RemoveInformer(ctx, s.obj); rerr != nil {
					logger.Error(rerr, "removing the "+s.kind()+" informer")
				}
			}
			for _, obj := range s.alsoRemove {
				if rerr := s.mgr.GetCache().RemoveInformer(ctx, obj); rerr != nil {
					logger.Error(rerr, fmt.Sprintf("removing the %T informer", obj))
				}
			}
			lastWhy = ""
		case why != lastWhy || time.Since(lastNotice) >= gateNoticeEvery:
			logger.Info(s.idle() + ": " + why + "; apply deploy/base")
			lastWhy, lastNotice = why, time.Now()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(every):
		}
	}
}

// servableText is what the log says the check found: servableLine, or
// "<name>s are servable".
func (s *gatedStarter) servableText() string {
	if s.servableLine != "" {
		return s.servableLine
	}
	return s.name + "s are servable"
}

// run builds the controller and runs it until ctx ends (nil) or it fails
// to start.
func (s *gatedStarter) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if s.start != nil {
		return s.start(ctx)
	}
	c, err := s.build(s.mgr)
	if err != nil {
		return err
	}
	return c.Start(ctx)
}

// check says why the kind is not servable, "" when it is: one uncached
// list of at most one object, cluster-wide, as the controller's informer
// lists them.
func (s *gatedStarter) check(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, gateCheckTimeout)
	defer cancel()
	plural := s.name + "s"
	return listWhy(s.mgr.GetAPIReader().List(ctx, s.list(), client.Limit(1)),
		"list", s.kind(), plural, "its ClusterRole lacks "+plural)
}

// listWhy says why a verb ("list" or "watch") of what, of kind, failed
// with err, "" when err is nil: the kind's CRD missing, or the operator
// may not (its rights lack it, as lacks says), or the error.
func listWhy(err error, verb, kind, what, lacks string) string {
	switch {
	case err == nil:
		return ""
	case meta.IsNoMatchError(err), apierrors.IsNotFound(err):
		return "the " + kind + " kind is not served (the " + kind + " CRD is missing)"
	case apierrors.IsForbidden(err):
		return "the operator may not " + verb + " " + what + " (" + lacks + ")"
	}
	if verb == "watch" {
		return what + " cannot be watched: " + err.Error()
	}
	return what + " cannot be listed: " + err.Error()
}
