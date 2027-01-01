// Package install is `runnel install`: it applies Runnel's own objects,
// embedded in the binary (manifests.go), to a cluster with server-side
// apply, sets up the coordinator's storage and the console's token, and
// waits for the Deployments. Last, it writes the RillRegistry starter and
// installs the basic starter rills (rills.go) unless told not to.
//
// It never deletes anything but, when asked, the platform Secret
// (platform.go). It refuses to downgrade: when the operator
// Deployment carries a version newer than the CLI's, nothing is applied.
package install

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/version"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"

	"runnel.stream/runnel/internal/imagemirror"
	"runnel.stream/runnel/internal/install/manifestgen"
	"runnel.stream/runnel/internal/kube/placement"
	"runnel.stream/runnel/internal/names"
)

const (
	// fieldManager owns every field Install applies.
	fieldManager = "runnel-install"
	// versionAnnotation on the four Deployments (operator, coordinator,
	// console, broker): the version of the CLI that applied them ("dev"
	// for a development build).
	versionAnnotation = names.APIGroup + "/version"
	// hashAnnotation on the four Deployments: the fingerprint of every
	// object applied (Secret values left out), for the fast path.
	hashAnnotation = names.APIGroup + "/manifest-hash"
	// tokenUIDAnnotation on the console's pod template: the UID (not the
	// value) of the Secret runnel-console, so that a recreated Secret rolls
	// the pod.
	tokenUIDAnnotation = names.APIGroup + "/console-token-uid"
	// storageAnnotation on the coordinator's pod template: a SHA-256 of the
	// storage ConfigMap's data and of the storage Secret's UID and
	// resourceVersion (never its values). The coordinator reads its storage
	// from environment variables, fixed at pod start, so a change of either
	// must roll its pods.
	storageAnnotation = names.APIGroup + "/storage"

	consoleName   = names.Product + "-console"
	consoleSecret = names.Product + "-console"
	consoleKey    = "token"
	storageName   = names.Product + "-storage"
	devVersion    = "dev"
	partOfLabel   = "app.kubernetes.io/part-of"
	// DefaultRegistry is where the release images are published.
	DefaultRegistry = "ghcr.io/runnel-stream"
)

// pollInterval is how often the waits look again.
var pollInterval = 2 * time.Second

// crdTimeout bounds the wait for the CRDs to be Established.
const crdTimeout = 2 * time.Minute

// deployments are those stamped with the version and the hash, and waited
// for; minio is waited for too when it is installed.
var deployments = []string{names.OperatorName, names.CoordinatorName, consoleName, names.BrokerName}

// images are the image names in the manifests, tagged dev, that Install
// rewrites to <registry>/<name>:<tag> wherever they appear in a container's
// image or arguments (the shim and the applier are arguments).
var images = []string{"runnel-operator", "runnel-coordinator", "runnel-console", "runnel-shim", "runnel-applier", "runnel-broker", "runnel-query"}

// Options are the choices of an install.
type Options struct {
	// Registry is prepended to the image names; "" leaves bare local names.
	Registry string
	// Tag is the tag of every Runnel image.
	Tag string
	// PullPolicy, when set, is the imagePullPolicy of Runnel's containers.
	PullPolicy string

	// Exactly one storage: a GCS bucket, an S3 bucket, or the dev MinIO.
	GCSBucket                      string
	S3Endpoint, S3Bucket, S3Region string
	S3PathStyle                    bool
	S3AccessKeyID                  string
	S3SecretAccessKey              string
	DevMinIO                       bool
	// DevMinIOPersistent, only with DevMinIO, keeps MinIO's data on a
	// PersistentVolumeClaim of the default storage class instead of in the
	// pod, so that it outlives the pod.
	DevMinIOPersistent bool

	// Version is the CLI's version (CLIVersion), stamped on the Deployments.
	Version string
	// Wait bounds the wait for the Deployments to be available; 0 skips it.
	Wait time.Duration
	// Reapply applies even when the cluster already has these manifests.
	Reapply bool
	// ForceConflicts takes over fields another field manager owns.
	ForceConflicts bool

	// SystemNodeSelector ("key=value") and SystemTolerations
	// ("key=value:Effect" or "key:Effect") place Runnel's own pods: the
	// Deployments installed here and, through the console's arguments, each
	// environment's applier. Never pipeline pods.
	SystemNodeSelector []string
	SystemTolerations  []string

	// WorkerNodeSelector ("key=value", or "key=a,b,c" for a label that is
	// one of these), when given, names the machines pipelines run on, those
	// that fulfil every term: a coordinator then runs on each of them (the
	// DaemonSet names.WorkerCoordinatorName) and carries the runs, and the
	// coordinator Deployment becomes the one base replica beside the
	// operator, for the queue API while no such machine is there.
	// WorkerTolerations ("key=value:Effect" or "key:Effect") are that
	// DaemonSet's; they need the selector. CoordinatorReplicas and
	// CoordinatorMemoryRequest are then ignored, with a warning: one worker
	// runs per machine, and its memory request is its limit.
	WorkerNodeSelector []string
	WorkerTolerations  []string

	// CoordinatorReplicas, when above 0, is the coordinator Deployment's
	// spec.replicas; 0 leaves the manifest's value (2).
	CoordinatorReplicas int

	// CoordinatorMemoryRequest and CoordinatorMemoryLimit, when set, are
	// quantities for the coordinator container's memory request and limit;
	// empty leaves the manifest's (768Mi and 2Gi). The coordinator's
	// --memory-limit follows the container's limit through the downward API.
	CoordinatorMemoryRequest string
	CoordinatorMemoryLimit   string

	// PullDeadline, when set, is a duration for the operator's
	// --pull-deadline; empty leaves the operator's default (5m).
	PullDeadline string

	// ImageMirrors are FROM=TO values for the operator's --image-mirror;
	// empty: node images are pulled from where they are named.
	ImageMirrors []string

	// PlatformURL and PlatformToken, given together, enrol the cluster with
	// a Runnel platform (platform.go); PlatformDisconnect, given alone,
	// removes the connection. With none, an existing connection is kept.
	PlatformURL        string
	PlatformToken      string
	PlatformDisconnect bool
	// HTTPClient makes the enrolment request; nil is a client with a 30 s
	// timeout.
	HTTPClient *http.Client

	// Local words the advice in errors for the cluster of `runnel up`, which
	// `runnel install` and a plain kubectl do not address.
	Local bool

	// NoRills skips the starter rills (rills.go): no RillRegistry starter
	// is written and no rill installed.
	NoRills bool
}

// With worker coordinators: each one's memory limit when
// --coordinator-memory-limit is not given, and the base replica's memory
// and segment cache. A worker's request is its limit, and so is the base
// replica's: the scheduler then keeps the whole of it on the machine, and
// a coordinator that goes over is killed alone, never its machine.
var (
	defaultWorkerCoordinatorMemory = resource.MustParse("2Gi")
	baseCoordinatorMemory          = resource.MustParse("512Mi")
)

const baseCoordinatorCache = "64Mi"

// baseCoordinatorQueueRequests is the base replica's --queue-requests. A
// push holds about 3 x 8 MiB = 24 MiB (queueapi.Options.MaxInFlight), so the
// default, 32, could hold 768 MiB. The Go collector holds the heap to 90% of
// the 512 MiB, 460 MiB: less the cache (64 MiB) and what the process takes
// when idle (about 35 MiB), 361 MiB are left, 15 pushes. 8 pushes hold
// 192 MiB and leave about 169 MiB for the rest, above all the run history
// any replica writes, whose two buffers hold up to 64 MiB each.
const baseCoordinatorQueueRequests = 8

// maxCoordinatorReplicas bounds --coordinator-replicas.
const maxCoordinatorReplicas = 10

// The coordinator container's memory request and limit in
// deploy/base/coordinator.yaml, and the smallest limit
// --coordinator-memory-limit takes.
var (
	defaultCoordinatorMemoryRequest = resource.MustParse("768Mi")
	defaultCoordinatorMemoryLimit   = resource.MustParse("2Gi")
	minCoordinatorMemoryLimit       = resource.MustParse("64Mi")
)

// minPullDeadline is the smallest --pull-deadline.
const minPullDeadline = time.Minute

var (
	tagRE      = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)
	registryRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9._:/-]*[a-z0-9])?/?$`)
)

// Validate checks the options alone, before any cluster is contacted.
func (o *Options) Validate() error {
	n := 0
	if o.GCSBucket != "" {
		n++
	}
	if o.S3Bucket != "" {
		n++
	}
	if o.DevMinIO {
		n++
	}
	if n != 1 {
		return errors.New("choose exactly one storage: --gcs-bucket, --s3-bucket (with --s3-region) or --dev-minio")
	}
	if o.DevMinIOPersistent && !o.DevMinIO {
		return errors.New("--dev-minio-persistent goes with --dev-minio")
	}
	if o.S3Bucket == "" && (o.S3Endpoint != "" || o.S3Region != "" || o.S3PathStyle) {
		return errors.New("--s3-endpoint, --s3-region and --s3-path-style go with --s3-bucket")
	}
	if o.S3Bucket != "" {
		if o.S3Region == "" {
			return errors.New("--s3-bucket needs --s3-region")
		}
		if o.S3AccessKeyID == "" || o.S3SecretAccessKey == "" {
			return errors.New("--s3-bucket needs the credentials in AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
		}
	}
	if strings.HasPrefix(o.Tag, "sha256:") {
		return errors.New("--tag must be a tag; one digest cannot name seven different images")
	}
	if !tagRE.MatchString(o.Tag) {
		return fmt.Errorf("--tag %q is not an image tag", o.Tag)
	}
	if o.Registry != "" && !registryRE.MatchString(o.Registry) {
		return fmt.Errorf("--registry %q is not a registry path", o.Registry)
	}
	switch corev1.PullPolicy(o.PullPolicy) {
	case "", corev1.PullAlways, corev1.PullIfNotPresent, corev1.PullNever:
	default:
		return fmt.Errorf("--image-pull-policy %q: give Always, IfNotPresent or Never", o.PullPolicy)
	}
	if o.Version == "" {
		return errors.New("no version")
	}
	if _, _, err := o.placement(); err != nil {
		return err
	}
	if _, _, _, err := o.workerPlacement(); err != nil {
		return err
	}
	if o.CoordinatorReplicas < 0 || o.CoordinatorReplicas > maxCoordinatorReplicas {
		return fmt.Errorf("--coordinator-replicas %d: give 1 to %d (0 keeps the default)", o.CoordinatorReplicas, maxCoordinatorReplicas)
	}
	if _, _, err := o.coordinatorMemory(); err != nil {
		return err
	}
	if o.PullDeadline != "" {
		d, err := time.ParseDuration(o.PullDeadline)
		if err != nil {
			return fmt.Errorf("--pull-deadline %q is not a duration (such as 30m)", o.PullDeadline)
		}
		if d < minPullDeadline {
			return fmt.Errorf("--pull-deadline %s: give at least 1m", o.PullDeadline)
		}
	}
	if _, err := imagemirror.Parse(o.ImageMirrors); err != nil {
		return err
	}
	return o.validatePlatform()
}

// coordinatorMemory is the parsed CoordinatorMemoryRequest and
// CoordinatorMemoryLimit, nil when unset. The request may not exceed the
// limit in effect, the manifest's when only one is given.
func (o *Options) coordinatorMemory() (req, lim *resource.Quantity, err error) {
	parse := func(flag, s string) (*resource.Quantity, error) {
		if s == "" {
			return nil, nil
		}
		q, err := resource.ParseQuantity(s)
		if err != nil {
			return nil, fmt.Errorf("--%s %q is not a quantity (such as 256Mi or 1Gi)", flag, s)
		}
		if q.Sign() <= 0 {
			return nil, fmt.Errorf("--%s %s: give more than 0", flag, s)
		}
		return &q, nil
	}
	if req, err = parse("coordinator-memory-request", o.CoordinatorMemoryRequest); err != nil {
		return nil, nil, err
	}
	if lim, err = parse("coordinator-memory-limit", o.CoordinatorMemoryLimit); err != nil {
		return nil, nil, err
	}
	if lim != nil && lim.Cmp(minCoordinatorMemoryLimit) < 0 {
		return nil, nil, fmt.Errorf("--coordinator-memory-limit %s: give at least %s", lim, &minCoordinatorMemoryLimit)
	}
	if len(o.WorkerNodeSelector) > 0 {
		// A worker's request is its limit: the one given is ignored, and the
		// limit may be below the manifest's request.
		return req, lim, nil
	}
	switch {
	case req != nil && lim != nil:
		if req.Cmp(*lim) > 0 {
			return nil, nil, fmt.Errorf("--coordinator-memory-request %s is above --coordinator-memory-limit %s", req, lim)
		}
	case req != nil:
		if req.Cmp(defaultCoordinatorMemoryLimit) > 0 {
			return nil, nil, fmt.Errorf("--coordinator-memory-request %s is above the default limit %s: also give --coordinator-memory-limit",
				req, &defaultCoordinatorMemoryLimit)
		}
	case lim != nil:
		if defaultCoordinatorMemoryRequest.Cmp(*lim) > 0 {
			return nil, nil, fmt.Errorf("--coordinator-memory-limit %s is below the default request %s: also give --coordinator-memory-request, at most the limit",
				lim, &defaultCoordinatorMemoryRequest)
		}
	}
	return req, lim, nil
}

// workerSelector names the worker machines: those with every label of
// labels and, for every requirement of oneOf, a label that is one of its
// values.
type workerSelector struct {
	labels map[string]string
	oneOf  []corev1.NodeSelectorRequirement
}

func (s workerSelector) empty() bool { return len(s.labels) == 0 && len(s.oneOf) == 0 }

// parseWorkerSelector reads the terms of --worker-node-selector:
// "key=value", as placement.ParseNodeSelector reads it, and "key=a,b,c", at
// least two values, none empty and none twice. No key twice. An error names
// the term.
func parseWorkerSelector(terms []string) (workerSelector, error) {
	var s workerSelector
	var single []string
	for _, term := range terms {
		k, list, _ := strings.Cut(term, "=")
		if !strings.Contains(list, ",") {
			single = append(single, term)
			continue
		}
		values := strings.Split(list, ",")
		for i, v := range values {
			if v == "" {
				return workerSelector{}, fmt.Errorf("%q: an empty value in the list", term)
			}
			if _, err := placement.ParseNodeSelector([]string{k + "=" + v}); err != nil {
				return workerSelector{}, fmt.Errorf("%q: %w", term, err)
			}
			if slices.Contains(values[:i], v) {
				return workerSelector{}, fmt.Errorf("%q: value %s given twice", term, v)
			}
		}
		if slices.ContainsFunc(s.oneOf, func(r corev1.NodeSelectorRequirement) bool { return r.Key == k }) {
			return workerSelector{}, fmt.Errorf("%q: key %s given twice", term, k)
		}
		s.oneOf = append(s.oneOf, corev1.NodeSelectorRequirement{Key: k, Operator: corev1.NodeSelectorOpIn, Values: values})
	}
	var err error
	if s.labels, err = placement.ParseNodeSelector(single); err != nil {
		return workerSelector{}, err
	}
	for _, r := range s.oneOf {
		if _, dup := s.labels[r.Key]; dup {
			return workerSelector{}, fmt.Errorf("%q: key %s given twice", r.Key+"="+strings.Join(r.Values, ","), r.Key)
		}
	}
	return s, nil
}

// workerPlacement is the parsed WorkerNodeSelector and WorkerTolerations;
// workers is whether worker coordinators are asked for.
func (o *Options) workerPlacement() (sel workerSelector, tols []corev1.Toleration, workers bool, err error) {
	if sel, err = parseWorkerSelector(o.WorkerNodeSelector); err != nil {
		return workerSelector{}, nil, false, fmt.Errorf("--worker-node-selector %w", err)
	}
	if tols, err = placement.ParseTolerations(o.WorkerTolerations); err != nil {
		return workerSelector{}, nil, false, fmt.Errorf("--worker-toleration %w", err)
	}
	if len(tols) > 0 && sel.empty() {
		return workerSelector{}, nil, false, errors.New("--worker-toleration needs --worker-node-selector: without it a coordinator would run on every machine the toleration admits")
	}
	return sel, tols, !sel.empty(), nil
}

// warnIgnored prints a line for each option that worker coordinators make
// meaningless.
func (o *Options) warnIgnored(out io.Writer) {
	if len(o.WorkerNodeSelector) == 0 {
		return
	}
	if o.CoordinatorReplicas > 0 {
		fmt.Fprintf(out, "warning: --coordinator-replicas %d is ignored with --worker-node-selector: one coordinator runs on each of those machines, and one base coordinator beside the operator\n", o.CoordinatorReplicas)
	}
	if o.CoordinatorMemoryRequest != "" {
		fmt.Fprintf(out, "warning: --coordinator-memory-request %s is ignored with --worker-node-selector: a coordinator's request is its limit (--coordinator-memory-limit)\n", o.CoordinatorMemoryRequest)
	}
}

// placement is the parsed SystemNodeSelector and SystemTolerations.
func (o *Options) placement() (map[string]string, []corev1.Toleration, error) {
	sel, err := placement.ParseNodeSelector(o.SystemNodeSelector)
	if err != nil {
		return nil, nil, fmt.Errorf("--system-node-selector %w", err)
	}
	tols, err := placement.ParseTolerations(o.SystemTolerations)
	if err != nil {
		return nil, nil, fmt.Errorf("--system-toleration %w", err)
	}
	return sel, tols, nil
}

// CLIVersion is the version of this binary from its build information:
// the module version of a tagged release, otherwise "dev".
func CLIVersion() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return devVersion
	}
	return versionOf(bi.Main.Version)
}

var (
	releaseRE = regexp.MustCompile(`^v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$`)
	pseudoRE  = regexp.MustCompile(`(^|[-.])(0\.)?\d{14}-[0-9a-f]{12}$`)
)

// versionOf maps a module version to the version Install stamps: a release
// (or pre-release) as is; "(devel)", a pseudo-version or a +dirty build is
// "dev".
func versionOf(v string) string {
	if !releaseRE.MatchString(v) || pseudoRE.MatchString(v) {
		return devVersion
	}
	return v
}

// ImageTag is the tag of the published images that match the CLI version:
// the version without its leading "v". A development build has none.
func ImageTag(version string) (tag string, ok bool) {
	if versionOf(version) == devVersion {
		return "", false
	}
	return strings.TrimPrefix(version, "v"), true
}

// checkVersion refuses to install cli over a newer installed version. A
// development CLI never refuses but warns over a release.
func checkVersion(installed, cli string, out io.Writer) error {
	if installed == "" {
		return nil
	}
	iv, ierr := version.ParseSemantic(installed)
	cv, cerr := version.ParseSemantic(cli)
	switch {
	case cerr != nil && ierr == nil:
		fmt.Fprintf(out, "warning: the cluster runs Runnel %s; this CLI is a development build (%s) and installs over it\n", installed, cli)
		return nil
	case cerr != nil || ierr != nil:
		return nil
	case iv.GreaterThan(cv):
		return fmt.Errorf("the cluster runs Runnel %s, newer than this CLI (%s): not downgrading; use a runnel CLI of %s or later", installed, cli, installed)
	}
	return nil
}

// image is the reference of a Runnel image name in registry at tag.
func image(registry, name, tag string) string {
	if registry == "" {
		return name + ":" + tag
	}
	return strings.TrimSuffix(registry, "/") + "/" + name + ":" + tag
}

// render returns the objects to apply, in the embedded order, with the
// images rewritten, the storage objects added and the Deployments stamped
// with the version (not yet the hash).
func render(o Options) ([]*unstructured.Unstructured, error) {
	objs, err := decodeFile("manifests/base.yaml")
	if err != nil {
		return nil, err
	}
	switch {
	case o.GCSBucket != "":
		gcs, err := decodeFile("manifests/gcs.yaml")
		if err != nil {
			return nil, err
		}
		if len(gcs) != 1 {
			return nil, errors.New("manifests/gcs.yaml: want one Deployment")
		}
		i := slices.IndexFunc(objs, func(u *unstructured.Unstructured) bool {
			return u.GetKind() == "Deployment" && u.GetName() == names.CoordinatorName
		})
		if i < 0 {
			return nil, errors.New("manifests/base.yaml has no coordinator Deployment")
		}
		objs[i] = gcs[0]
		objs = append(objs, configMap(map[string]string{"bucket": o.GCSBucket}))
	case o.S3Bucket != "":
		objs = append(objs, configMap(map[string]string{
			"endpoint":  o.S3Endpoint,
			"bucket":    o.S3Bucket,
			"region":    o.S3Region,
			"pathStyle": fmt.Sprint(o.S3PathStyle),
		}), storageSecret(o.S3AccessKeyID, o.S3SecretAccessKey))
	case o.DevMinIO:
		dev, err := decodeFile("manifests/dev-minio.yaml")
		if err != nil {
			return nil, err
		}
		if o.DevMinIOPersistent {
			if dev, err = persistMinIO(dev); err != nil {
				return nil, fmt.Errorf("manifests/dev-minio.yaml: %w", err)
			}
		}
		objs = append(objs, dev...)
	}

	sel, tols, err := o.placement()
	if err != nil {
		return nil, err
	}
	memReq, memLim, err := o.coordinatorMemory()
	if err != nil {
		return nil, err
	}
	wsel, wtols, workers, err := o.workerPlacement()
	if err != nil {
		return nil, err
	}
	var worker *unstructured.Unstructured
	rewrite := map[string]string{}
	for _, n := range images {
		rewrite[n+":dev"] = image(o.Registry, n, o.Tag)
	}
	for _, u := range objs {
		if u.GetKind() != "Deployment" {
			continue
		}
		if err := rewriteContainers(u, rewrite, o.PullPolicy); err != nil {
			return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
		}
		if slices.Contains(deployments, u.GetName()) {
			setAnnotation(u, versionAnnotation, o.Version)
		}
		if u.GetName() == names.CoordinatorName && workers {
			// Made of the Deployment as it is before the system placement.
			if worker, err = workerCoordinators(u, wsel, wtols, memLim, o.Version); err != nil {
				return nil, fmt.Errorf("DaemonSet %s: %w", names.WorkerCoordinatorName, err)
			}
			if err := baseCoordinator(u); err != nil {
				return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
			}
		}
		if err := place(u, sel, tols); err != nil {
			return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
		}
		if u.GetName() == names.CoordinatorName && workers {
			continue // one base replica, with its own memory: the flags below are the workers'
		}
		if u.GetName() == names.CoordinatorName && o.CoordinatorReplicas > 0 {
			if err := unstructured.SetNestedField(u.Object, int64(o.CoordinatorReplicas), "spec", "replicas"); err != nil {
				return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
			}
		}
		// One replica is replaced, not surged: the old pod stops before
		// the new one starts, a short gap instead of a roll-out stalled on
		// a node with no room for a second pod.
		if u.GetName() == names.CoordinatorName && o.CoordinatorReplicas == 1 {
			if err := unstructured.SetNestedMap(u.Object, map[string]any{
				"type": "RollingUpdate",
				"rollingUpdate": map[string]any{
					"maxSurge":       int64(0),
					"maxUnavailable": int64(1),
				},
			}, "spec", "strategy"); err != nil {
				return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
			}
		}
		if u.GetName() == names.CoordinatorName && (memReq != nil || memLim != nil) {
			if err := setContainerMemory(u, "coordinator", memReq, memLim); err != nil {
				return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
			}
		}
		if u.GetName() == names.OperatorName && o.PullDeadline != "" {
			if err := appendArgs(u, "--shim-image=", []string{"--pull-deadline=" + o.PullDeadline}); err != nil {
				return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
			}
		}
		if u.GetName() == names.OperatorName {
			var extra []string
			for _, m := range o.ImageMirrors {
				extra = append(extra, "--image-mirror="+m)
			}
			if err := appendArgs(u, "--shim-image=", extra); err != nil {
				return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
			}
		}
		if u.GetName() == consoleName {
			extra := placement.Args(placement.ApplierSelectorFlag, placement.ApplierTolerationFlag, sel, tols)
			if err := appendArgs(u, "--applier-image=", extra); err != nil {
				return nil, fmt.Errorf("Deployment %s: %w", u.GetName(), err)
			}
		}
	}
	if worker != nil {
		// Before the Deployment: the workers join while the coordinators of
		// an install without them still carry the runs (see Install).
		i := slices.IndexFunc(objs, func(u *unstructured.Unstructured) bool {
			return u.GetKind() == "Deployment" && u.GetName() == names.CoordinatorName
		})
		objs = slices.Insert(objs, i, worker)
	}
	return objs, nil
}

// The dev MinIO: its Deployment, the volume mounted at /data, and the
// claim that DevMinIOPersistent puts there.
const (
	minioName      = "minio"
	minioVolume    = "data"
	minioClaim     = names.Product + "-minio-data"
	minioClaimSize = "10Gi"
)

// persistMinIO makes the MinIO Deployment among dev keep its data on a
// claim, which it adds in the Deployment's namespace. The claim names no
// storage class: the cluster's default one serves it.
func persistMinIO(dev []*unstructured.Unstructured) ([]*unstructured.Unstructured, error) {
	i := slices.IndexFunc(dev, func(u *unstructured.Unstructured) bool {
		return u.GetKind() == "Deployment" && u.GetName() == minioName
	})
	if i < 0 {
		return nil, errors.New("no MinIO Deployment")
	}
	d := dev[i]
	vols, _, err := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "volumes")
	if err != nil {
		return nil, err
	}
	j := slices.IndexFunc(vols, func(v any) bool {
		m, ok := v.(map[string]any)
		return ok && m["name"] == minioVolume
	})
	if j < 0 {
		return nil, fmt.Errorf("Deployment %s has no volume %s", minioName, minioVolume)
	}
	vols[j] = map[string]any{
		"name":                  minioVolume,
		"persistentVolumeClaim": map[string]any{"claimName": minioClaim},
	}
	if err := unstructured.SetNestedSlice(d.Object, vols, "spec", "template", "spec", "volumes"); err != nil {
		return nil, err
	}
	// Two MinIO pods must never have the volume at once.
	if err := unstructured.SetNestedMap(d.Object, map[string]any{"type": "Recreate"}, "spec", "strategy"); err != nil {
		return nil, err
	}
	claim := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "PersistentVolumeClaim",
		"metadata": map[string]any{
			"name":      minioClaim,
			"namespace": d.GetNamespace(),
			"labels":    map[string]any{partOfLabel: names.Product},
		},
		"spec": map[string]any{
			"accessModes": []any{"ReadWriteOnce"},
			"resources":   map[string]any{"requests": map[string]any{"storage": minioClaimSize}},
		},
	}}
	return append(dev, claim), nil
}

// workerCoordinators is the DaemonSet of the coordinators on the machines
// sel names, made of the coordinator Deployment dep (its images rewritten,
// not yet placed): the same pod, with the role label, the priority class
// that may evict, sel and tols, and a memory request equal to its limit
// (lim, or the default).
func workerCoordinators(dep *unstructured.Unstructured, sel workerSelector, tols []corev1.Toleration, lim *resource.Quantity, version string) (*unstructured.Unstructured, error) {
	tmpl, ok, err := unstructured.NestedMap(dep.Object, "spec", "template")
	if err != nil || !ok {
		return nil, fmt.Errorf("the coordinator Deployment has no pod template: %v", err)
	}
	labels := map[string]any{}
	for k, v := range dep.GetLabels() {
		labels[k] = v
	}
	ds := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "DaemonSet",
		"metadata": map[string]any{
			"name":      names.WorkerCoordinatorName,
			"namespace": dep.GetNamespace(),
			"labels":    labels,
		},
		"spec": map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{
				"app.kubernetes.io/name":   names.CoordinatorName,
				names.LabelCoordinatorRole: names.CoordinatorRoleWorker,
			}},
			// The old pod of a machine stops before its new one starts, one
			// machine after another: with a request equal to the limit a
			// full machine has no room for both. The old one hands its runs
			// over when it stops.
			"updateStrategy": map[string]any{
				"type":          "RollingUpdate",
				"rollingUpdate": map[string]any{"maxSurge": int64(0), "maxUnavailable": int64(1)},
			},
			"template": runtime.DeepCopyJSON(tmpl),
		},
	}}
	if err := unstructured.SetNestedField(ds.Object, names.CoordinatorRoleWorker, "spec", "template", "metadata", "labels", names.LabelCoordinatorRole); err != nil {
		return nil, err
	}
	// Unlike the Deployment's pods it may evict: it can run on its machine
	// only, which pipeline pods may have filled before it was created.
	if err := unstructured.SetNestedField(ds.Object, names.WorkerPriorityClass, "spec", "template", "spec", "priorityClassName"); err != nil {
		return nil, err
	}
	setAnnotation(ds, versionAnnotation, version)
	if err := place(ds, sel.labels, tols); err != nil {
		return nil, err
	}
	// A node selector names one value per label; several need an affinity.
	// The DaemonSet wants a machine that fulfils both.
	if len(sel.oneOf) > 0 {
		req, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: sel.oneOf}},
		})
		if err != nil {
			return nil, err
		}
		if err := unstructured.SetNestedMap(ds.Object, req, "spec", "template", "spec", "affinity", "nodeAffinity", "requiredDuringSchedulingIgnoredDuringExecution"); err != nil {
			return nil, err
		}
	}
	if lim == nil {
		lim = &defaultWorkerCoordinatorMemory
	}
	return ds, setContainerMemory(ds, "coordinator", lim, lim)
}

// baseCoordinator makes the coordinator Deployment dep the base replica
// beside worker coordinators: one pod that announces itself as base
// (--base: it owns a run only while no worker is a member), replaced
// rather than surged, with a small cache, fewer queue requests at once and
// a memory request equal to its limit.
func baseCoordinator(dep *unstructured.Unstructured) error {
	if err := unstructured.SetNestedField(dep.Object, int64(1), "spec", "replicas"); err != nil {
		return err
	}
	if err := unstructured.SetNestedMap(dep.Object, map[string]any{
		"type":          "RollingUpdate",
		"rollingUpdate": map[string]any{"maxSurge": int64(0), "maxUnavailable": int64(1)},
	}, "spec", "strategy"); err != nil {
		return err
	}
	// A later argument of the same name wins.
	if err := appendArgs(dep, "--segment-cache-bytes=", []string{"--segment-cache-bytes=" + baseCoordinatorCache,
		fmt.Sprintf("--queue-requests=%d", baseCoordinatorQueueRequests), "--base"}); err != nil {
		return err
	}
	return setContainerMemory(dep, "coordinator", &baseCoordinatorMemory, &baseCoordinatorMemory)
}

// setContainerMemory sets the memory request and limit (each when not
// nil) of u's container named name.
func setContainerMemory(u *unstructured.Unstructured, name string, req, lim *resource.Quantity) error {
	cs, ok, err := unstructured.NestedSlice(u.Object, "spec", "template", "spec", "containers")
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("no containers")
	}
	for i, c := range cs {
		m, ok := c.(map[string]any)
		if !ok || m["name"] != name {
			continue
		}
		for _, v := range []struct {
			field string
			q     *resource.Quantity
		}{{"requests", req}, {"limits", lim}} {
			if v.q == nil {
				continue
			}
			if err := unstructured.SetNestedField(m, v.q.String(), "resources", v.field, "memory"); err != nil {
				return err
			}
		}
		cs[i] = m
		return unstructured.SetNestedSlice(u.Object, cs, "spec", "template", "spec", "containers")
	}
	return fmt.Errorf("no container %s", name)
}

// place merges the node selector and the tolerations into u's pod
// template; nothing is written when both are empty.
func place(u *unstructured.Unstructured, sel map[string]string, tols []corev1.Toleration) error {
	if len(sel) > 0 {
		have, _, err := unstructured.NestedStringMap(u.Object, "spec", "template", "spec", "nodeSelector")
		if err != nil {
			return err
		}
		if have == nil {
			have = map[string]string{}
		}
		for k, v := range sel {
			have[k] = v
		}
		if err := unstructured.SetNestedStringMap(u.Object, have, "spec", "template", "spec", "nodeSelector"); err != nil {
			return err
		}
	}
	if len(tols) > 0 {
		have, _, err := unstructured.NestedSlice(u.Object, "spec", "template", "spec", "tolerations")
		if err != nil {
			return err
		}
		for _, t := range tols {
			m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&t)
			if err != nil {
				return err
			}
			if !slices.ContainsFunc(have, func(h any) bool { return equality.Semantic.DeepEqual(h, any(m)) }) {
				have = append(have, any(m))
			}
		}
		if err := unstructured.SetNestedSlice(u.Object, have, "spec", "template", "spec", "tolerations"); err != nil {
			return err
		}
	}
	return nil
}

// appendArgs appends extra to the arguments of the container that has one
// beginning with flag: --applier-image= for the console's, --shim-image=
// for the operator's.
func appendArgs(u *unstructured.Unstructured, flag string, extra []string) error {
	if len(extra) == 0 {
		return nil
	}
	cs, _, err := unstructured.NestedSlice(u.Object, "spec", "template", "spec", "containers")
	if err != nil {
		return err
	}
	for _, c := range cs {
		m, _ := c.(map[string]any)
		args, _ := m["args"].([]any)
		if !slices.ContainsFunc(args, func(a any) bool { s, _ := a.(string); return strings.HasPrefix(s, flag) }) {
			continue
		}
		// args is []any and extra []string: append(args, extra...) does not
		// compile, so each string is added on its own.
		for _, e := range extra {
			args = append(args, e)
		}
		m["args"] = args
		return unstructured.SetNestedSlice(u.Object, cs, "spec", "template", "spec", "containers")
	}
	return fmt.Errorf("no container takes %s", strings.TrimSuffix(flag, "="))
}

func decodeFile(name string) ([]*unstructured.Unstructured, error) {
	b, err := manifests.ReadFile(name)
	if err != nil {
		return nil, err
	}
	ms, err := manifestgen.Decode(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	out := make([]*unstructured.Unstructured, len(ms))
	for i, m := range ms {
		out[i] = &unstructured.Unstructured{Object: m}
	}
	return out, nil
}

func configMap(data map[string]string) *unstructured.Unstructured {
	d := map[string]any{}
	for k, v := range data {
		d[k] = v
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name": storageName, "namespace": names.SystemNamespace,
			"labels": map[string]any{partOfLabel: names.Product},
		},
		"data": d,
	}}
}

func storageSecret(id, key string) *unstructured.Unstructured {
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Secret",
		"metadata": map[string]any{
			"name": storageName, "namespace": names.SystemNamespace,
			"labels": map[string]any{partOfLabel: names.Product},
		},
		"type": "Opaque",
		"data": map[string]any{"accessKeyID": b64(id), "secretAccessKey": b64(key)},
	}}
}

// rewriteContainers replaces the dev image names in the images and
// arguments of u's containers and init containers, and sets the pull
// policy of the containers it rewrote.
func rewriteContainers(u *unstructured.Unstructured, rewrite map[string]string, pull string) error {
	for _, field := range []string{"containers", "initContainers"} {
		cs, found, err := unstructured.NestedSlice(u.Object, "spec", "template", "spec", field)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		for _, c := range cs {
			m, ok := c.(map[string]any)
			if !ok {
				continue
			}
			img, _ := m["image"].(string)
			if r, ok := rewrite[img]; ok {
				m["image"] = r
				if pull != "" {
					m["imagePullPolicy"] = pull
				}
			}
			if args, ok := m["args"].([]any); ok {
				for i, a := range args {
					s, ok := a.(string)
					if !ok {
						continue
					}
					for from, to := range rewrite {
						if strings.HasSuffix(s, "="+from) {
							args[i] = strings.TrimSuffix(s, from) + to
						}
					}
				}
			}
		}
		if err := unstructured.SetNestedSlice(u.Object, cs, "spec", "template", "spec", field); err != nil {
			return err
		}
	}
	return nil
}

func setAnnotation(u *unstructured.Unstructured, k, v string) {
	a := u.GetAnnotations()
	if a == nil {
		a = map[string]string{}
	}
	a[k] = v
	u.SetAnnotations(a)
}

// manifestHash fingerprints the objects: the first 16 hex characters of a
// SHA-256 over their JSON (encoding/json sorts map keys). Secret values are
// left out, so the annotation reveals nothing of them; changed S3
// credentials need --reapply.
func manifestHash(objs []*unstructured.Unstructured) (string, error) {
	h := sha256.New()
	for _, u := range objs {
		o := u
		if u.GetKind() == "Secret" {
			o = u.DeepCopy()
			unstructured.RemoveNestedField(o.Object, "data")
			unstructured.RemoveNestedField(o.Object, "stringData")
		}
		b, err := json.Marshal(o.Object)
		if err != nil {
			return "", err
		}
		h.Write(b)
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// phase orders the apply: CRDs, then Namespaces, then everything else,
// then the Deployments and the worker coordinators' DaemonSet.
func phase(u *unstructured.Unstructured) int {
	switch u.GetKind() {
	case "CustomResourceDefinition":
		return 0
	case "Namespace":
		return 1
	case "Deployment", "DaemonSet":
		return 3
	}
	return 2
}

// Install applies Runnel to the cluster of cfg. See the package comment.
func Install(ctx context.Context, cfg *rest.Config, opt Options, out io.Writer) error {
	if err := opt.Validate(); err != nil {
		return err
	}
	objs, err := render(opt)
	if err != nil {
		return err
	}
	hash, err := manifestHash(objs)
	if err != nil {
		return err
	}
	opt.warnIgnored(out)
	_, _, workers, err := opt.workerPlacement()
	if err != nil {
		return err
	}
	kube, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	ns := names.SystemNamespace

	current, err := currentDeployments(ctx, kube)
	if err != nil {
		return err
	}
	if err := checkVersion(installedVersion(current), opt.Version, out); err != nil {
		return err
	}
	if !opt.Reapply {
		ok, err := upToDate(ctx, kube, current, hash, workers)
		if err != nil {
			return err
		}
		if ok {
			// The namespace exists: Runnel is installed.
			if err := configurePlatform(ctx, kube, opt, opt.HTTPClient, out); err != nil {
				return err
			}
			fmt.Fprintf(out, "Runnel %s is already up to date (run with --reapply to apply anyway)\n", opt.Version)
			// Retried here too: a first install may have found the
			// registry unreachable.
			return opt.starterRills(ctx, cfg, out)
		}
	}

	apply, resetMapper, err := serverSideApplier(cfg, opt.ForceConflicts)
	if err != nil {
		return err
	}
	applyOne := func(u *unstructured.Unstructured) error {
		if err := apply(ctx, u); err != nil {
			if apierrors.IsConflict(err) && !opt.ForceConflicts {
				return conflictError(u, err, opt.Local)
			}
			return fmt.Errorf("apply %s %s: %w", u.GetKind(), objName(u), err)
		}
		fmt.Fprintf(out, "applied %s %s\n", u.GetKind(), objName(u))
		return nil
	}

	slices.SortStableFunc(objs, func(a, b *unstructured.Unstructured) int { return phase(a) - phase(b) })
	var crds []string
	i := 0
	for ; i < len(objs) && phase(objs[i]) == 0; i++ {
		if err := applyOne(objs[i]); err != nil {
			return err
		}
		crds = append(crds, objs[i].GetName())
	}
	if err := waitEstablished(ctx, cfg, crds); err != nil {
		return err
	}
	resetMapper()
	for ; i < len(objs) && phase(objs[i]) == 1; i++ {
		if err := applyOne(objs[i]); err != nil {
			return err
		}
	}

	sec, created, err := ensureToken(ctx, kube)
	if err != nil {
		return err
	}
	if created {
		fmt.Fprintf(out, "created Secret %s/%s (the console's token)\n", ns, consoleSecret)
	}
	if err := configurePlatform(ctx, kube, opt, opt.HTTPClient, out); err != nil {
		return err
	}

	storageSecretApplied := slices.ContainsFunc(objs, func(u *unstructured.Unstructured) bool {
		return u.GetKind() == "Secret" && u.GetName() == storageName && u.GetNamespace() == ns
	})
	workersReady := false
	for _, u := range objs[i:] {
		if (u.GetKind() == "Deployment" && u.GetName() == names.CoordinatorName) || (u.GetKind() == "DaemonSet" && u.GetName() == names.WorkerCoordinatorName) {
			// Everything else, the storage objects included, is applied by
			// now: Deployments come last.
			sum, err := storageSum(ctx, kube, storageSecretApplied)
			if err != nil {
				return err
			}
			if err := unstructured.SetNestedField(u.Object, sum, "spec", "template", "metadata", "annotations", storageAnnotation); err != nil {
				return err
			}
		}
		if u.GetKind() == "DaemonSet" && u.GetName() == names.WorkerCoordinatorName {
			setAnnotation(u, hashAnnotation, hash)
		}
		if u.GetKind() == "Deployment" && slices.Contains(deployments, u.GetName()) {
			setAnnotation(u, hashAnnotation, hash)
			if u.GetName() == consoleName {
				if err := unstructured.SetNestedField(u.Object, string(sec.UID), "spec", "template", "metadata", "annotations", tokenUIDAnnotation); err != nil {
					return err
				}
			}
		}
		if err := applyOne(u); err != nil {
			return err
		}
		if u.GetKind() == "DaemonSet" && opt.Wait > 0 && carriesRuns(current[names.CoordinatorName]) {
			// The Deployment, applied next, becomes the small base replica:
			// its runs must find the workers, not go through that one.
			if err := waitWorkers(ctx, kube, opt.Wait, out); err != nil {
				return err
			}
			workersReady = true
		}
	}

	if opt.Wait > 0 {
		wait := slices.Clone(deployments)
		if opt.DevMinIO {
			wait = append(wait, minioName)
		}
		if err := waitAvailable(ctx, kube, wait, opt.Wait, opt.Local, out); err != nil {
			return err
		}
	}
	if !workers {
		// An earlier install with --worker-node-selector left the DaemonSet.
		// It goes last: its coordinators carry the runs until the
		// Deployment's full replicas are there.
		err := kube.AppsV1().DaemonSets(ns).Delete(ctx, names.WorkerCoordinatorName, metav1.DeleteOptions{})
		switch {
		case err == nil:
			fmt.Fprintf(out, "deleted DaemonSet %s/%s (no --worker-node-selector)\n", ns, names.WorkerCoordinatorName)
		case !apierrors.IsNotFound(err):
			return fmt.Errorf("delete DaemonSet %s/%s: %w", ns, names.WorkerCoordinatorName, err)
		}
	}
	if opt.Wait > 0 && workers && !workersReady {
		if err := waitWorkers(ctx, kube, opt.Wait, out); err != nil {
			return err
		}
	}
	fmt.Fprintf(out, "Runnel %s installed\n", opt.Version)
	return opt.starterRills(ctx, cfg, out)
}

// waitWorkers waits up to timeout for the worker coordinators: one ready
// pod of the applied template on every machine the DaemonSet wants one on.
// No such machine is no failure: a coordinator starts with each that comes.
func waitWorkers(ctx context.Context, kube kubernetes.Interface, timeout time.Duration, out io.Writer) error {
	ns := names.SystemNamespace
	deadline := time.Now().Add(timeout)
	state := "not seen yet"
	for {
		ds, err := kube.AppsV1().DaemonSets(ns).Get(ctx, names.WorkerCoordinatorName, metav1.GetOptions{})
		switch {
		case err != nil:
			state = err.Error()
		case ds.Status.ObservedGeneration < ds.Generation:
			state = "not yet seen by its controller"
		case ds.Status.DesiredNumberScheduled == 0:
			fmt.Fprintf(out, "DaemonSet %s/%s: no machine matches --worker-node-selector now; a coordinator starts on each that comes\n", ns, names.WorkerCoordinatorName)
			return nil
		case ds.Status.UpdatedNumberScheduled == ds.Status.DesiredNumberScheduled && ds.Status.NumberAvailable == ds.Status.DesiredNumberScheduled:
			fmt.Fprintf(out, "DaemonSet %s/%s is available on %d machines\n", ns, names.WorkerCoordinatorName, ds.Status.DesiredNumberScheduled)
			return nil
		default:
			state = fmt.Sprintf("%d of %d available, %d updated", ds.Status.NumberAvailable, ds.Status.DesiredNumberScheduled, ds.Status.UpdatedNumberScheduled)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("DaemonSet %s/%s is not available after %v: %s; see `kubectl -n %s get pods,events` (each of these machines needs room for its coordinator's memory and CPU requests; an upgrade takes them one after another)",
				ns, names.WorkerCoordinatorName, timeout, state, ns)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// conflictError is err, which says that another field manager owns fields of
// u, with what to do about it.
func conflictError(u *unstructured.Unstructured, err error, local bool) error {
	do := "run `runnel install --force-conflicts` once to take them over"
	if local {
		do = "undo what it changed, then run `runnel up` again"
	}
	return fmt.Errorf("apply %s %s: %w\nanother tool (kubectl apply?) owns these fields; %s", u.GetKind(), objName(u), err, do)
}

// InstallCommand is the command that installs or upgrades Runnel in the
// user's cluster or, with local, in the one of `runnel up`.
func InstallCommand(local bool) string {
	if local {
		return "runnel up"
	}
	return "runnel install"
}

// starterRills runs the starter-rill step unless NoRills.
func (o *Options) starterRills(ctx context.Context, cfg *rest.Config, out io.Writer) error {
	if o.NoRills {
		return nil
	}
	return installRills(ctx, cfg, out)
}

// currentDeployments are Runnel's Deployments the cluster has, by name.
func currentDeployments(ctx context.Context, kube kubernetes.Interface) (map[string]*appsv1.Deployment, error) {
	ns := names.SystemNamespace
	current := map[string]*appsv1.Deployment{}
	for _, name := range deployments {
		d, err := kube.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, fmt.Errorf("read Deployment %s/%s: %w", ns, name, err)
		default:
			current[name] = d
		}
	}
	return current, nil
}

// InstalledVersion is the version of the Runnel in the cluster of cfg, as
// Install stamped it; empty when none is installed.
func InstalledVersion(ctx context.Context, cfg *rest.Config) (string, error) {
	kube, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return "", err
	}
	current, err := currentDeployments(ctx, kube)
	if err != nil {
		return "", err
	}
	return installedVersion(current), nil
}

// installedVersion is the highest version among the Deployments' version
// annotations (semver order); when none is a release, the first one found.
func installedVersion(current map[string]*appsv1.Deployment) string {
	var best string
	var bestV *version.Version
	for _, name := range deployments {
		d := current[name]
		if d == nil {
			continue
		}
		a := d.Annotations[versionAnnotation]
		if a == "" {
			continue
		}
		v, err := version.ParseSemantic(a)
		switch {
		case err != nil:
			if best == "" {
				best = a
			}
		case bestV == nil || v.GreaterThan(bestV):
			best, bestV = a, v
		}
	}
	return best
}

// storageSum reads the storage ConfigMap (and, when withSecret, the
// storage Secret) from the cluster and fingerprints the ConfigMap's data
// and the Secret's UID and resourceVersion. No credential is hashed.
func storageSum(ctx context.Context, kube kubernetes.Interface, withSecret bool) (string, error) {
	ns := names.SystemNamespace
	cm, err := kube.CoreV1().ConfigMaps(ns).Get(ctx, storageName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("read ConfigMap %s/%s: %w", ns, storageName, err)
	}
	b, err := json.Marshal(cm.Data)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write(b)
	if withSecret {
		s, err := kube.CoreV1().Secrets(ns).Get(ctx, storageName, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("read Secret %s/%s: %w", ns, storageName, err)
		}
		fmt.Fprintf(h, "\n%s\n%s", s.UID, s.ResourceVersion)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func objName(u *unstructured.Unstructured) string {
	if u.GetNamespace() == "" {
		return u.GetName()
	}
	return u.GetNamespace() + "/" + u.GetName()
}

// carriesRuns reports whether d, the coordinator Deployment before this
// install (nil: none), is up and one of full replicas, not the base one
// beside worker coordinators.
func carriesRuns(d *appsv1.Deployment) bool {
	return d != nil && d.Status.AvailableReplicas > 0 && !slices.ContainsFunc(d.Spec.Template.Spec.Containers, func(c corev1.Container) bool {
		return slices.Contains(c.Args, "--base")
	})
}

// upToDate reports whether the four Deployments carry hash, the DaemonSet
// of the worker coordinators carries it too (workers) or is not there (not
// workers), the token Secret exists and the console's pod template names
// its UID.
func upToDate(ctx context.Context, kube kubernetes.Interface, current map[string]*appsv1.Deployment, hash string, workers bool) (bool, error) {
	for _, name := range deployments {
		d := current[name]
		if d == nil || d.Annotations[hashAnnotation] != hash {
			return false, nil
		}
	}
	ds, err := kube.AppsV1().DaemonSets(names.SystemNamespace).Get(ctx, names.WorkerCoordinatorName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		if workers {
			return false, nil
		}
	case err != nil:
		return false, fmt.Errorf("read DaemonSet %s/%s: %w", names.SystemNamespace, names.WorkerCoordinatorName, err)
	case !workers || ds.Annotations[hashAnnotation] != hash:
		return false, nil
	}
	sec, err := kube.CoreV1().Secrets(names.SystemNamespace).Get(ctx, consoleSecret, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read Secret %s/%s: %w", names.SystemNamespace, consoleSecret, err)
	}
	return current[consoleName].Spec.Template.Annotations[tokenUIDAnnotation] == string(sec.UID), nil
}

// ensureToken returns the Secret runnel-console, creating it with a fresh
// token (32 random bytes, hex) if it does not exist. An existing Secret is
// left exactly as it is; the token is never printed.
func ensureToken(ctx context.Context, kube kubernetes.Interface) (*corev1.Secret, bool, error) {
	ns := names.SystemNamespace
	cur, err := kube.CoreV1().Secrets(ns).Get(ctx, consoleSecret, metav1.GetOptions{})
	if err == nil {
		return cur, false, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, false, fmt.Errorf("read Secret %s/%s (the console's token): %w", ns, consoleSecret, err)
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return nil, false, err
	}
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: consoleSecret, Namespace: ns,
			Labels: map[string]string{partOfLabel: names.Product},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{consoleKey: []byte(hex.EncodeToString(b))},
	}
	made, err := kube.CoreV1().Secrets(ns).Create(ctx, s, metav1.CreateOptions{FieldManager: fieldManager})
	if apierrors.IsAlreadyExists(err) {
		// Created concurrently: keep that one.
		cur, err = kube.CoreV1().Secrets(ns).Get(ctx, consoleSecret, metav1.GetOptions{})
		if err != nil {
			return nil, false, fmt.Errorf("read Secret %s/%s: %w", ns, consoleSecret, err)
		}
		return cur, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("create Secret %s/%s (the console's token): %w", ns, consoleSecret, err)
	}
	return made, true, nil
}

// serverSideApplier applies objects with server-side apply as
// fieldManager, conflicts forced only when asked. reset forgets the
// discovered API resources (after CRDs are applied).
func serverSideApplier(cfg *rest.Config, force bool) (apply func(context.Context, *unstructured.Unstructured) error, reset func(), err error) {
	dc, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	disc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(memory.NewMemCacheClient(disc))
	apply = func(ctx context.Context, obj *unstructured.Unstructured) error {
		gvk := obj.GroupVersionKind()
		m, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		if err != nil {
			return err
		}
		body, err := obj.MarshalJSON()
		if err != nil {
			return err
		}
		var ri dynamic.ResourceInterface = dc.Resource(m.Resource)
		if m.Scope.Name() == meta.RESTScopeNameNamespace {
			ri = dc.Resource(m.Resource).Namespace(obj.GetNamespace())
		}
		_, err = ri.Patch(ctx, obj.GetName(), types.ApplyPatchType, body,
			metav1.PatchOptions{FieldManager: fieldManager, Force: &force})
		return err
	}
	return apply, mapper.Reset, nil
}

var crdResource = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}

// waitEstablished waits for the CRDs to be Established.
func waitEstablished(ctx context.Context, cfg *rest.Config, crds []string) error {
	dc, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return err
	}
	for _, name := range crds {
		var last error
		err := wait.PollUntilContextTimeout(ctx, pollInterval/4, crdTimeout, true, func(ctx context.Context) (bool, error) {
			u, err := dc.Resource(crdResource).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				last = err
				return false, nil
			}
			conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
			for _, c := range conds {
				m, _ := c.(map[string]any)
				if m["type"] == "Established" && m["status"] == "True" {
					return true, nil
				}
			}
			return false, nil
		})
		if err != nil {
			return fmt.Errorf("CustomResourceDefinition %s is not Established after %v (last error: %v)", name, crdTimeout, last)
		}
	}
	return nil
}

// waitAvailable waits up to timeout for the Deployments to be rolled out
// and available.
func waitAvailable(ctx context.Context, kube kubernetes.Interface, deps []string, timeout time.Duration, local bool, out io.Writer) error {
	fmt.Fprintf(out, "waiting up to %v for the Deployments to be available\n", timeout)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ns := names.SystemNamespace
	for _, name := range deps {
		var last error
		var dep *appsv1.Deployment
		err := wait.PollUntilContextCancel(ctx, pollInterval, true, func(ctx context.Context) (bool, error) {
			d, err := kube.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				last = err
				return false, nil
			}
			dep, last = d, nil
			return rolledOut(d), nil
		})
		if err != nil {
			state := "not found"
			if dep != nil {
				st := dep.Status
				state = fmt.Sprintf("%d of %d replicas available, %d updated", st.AvailableReplicas, replicas(dep), st.UpdatedReplicas)
			}
			if last != nil {
				state += fmt.Sprintf(" (last error: %v)", last)
			}
			see := "see `kubectl -n " + ns + " get pods,events`"
			if local {
				see = "see `runnel status`, and run `runnel up` again to go on waiting"
			}
			return fmt.Errorf("Deployment %s/%s is not available after %v: %s; %s", ns, name, timeout, state, see)
		}
		fmt.Fprintf(out, "Deployment %s/%s is available\n", ns, name)
	}
	return nil
}

func replicas(d *appsv1.Deployment) int32 {
	if d.Spec.Replicas != nil {
		return *d.Spec.Replicas
	}
	return 1
}

func rolledOut(d *appsv1.Deployment) bool {
	want := replicas(d)
	st := d.Status
	return st.ObservedGeneration >= d.Generation && st.UpdatedReplicas == want &&
		st.AvailableReplicas == want && st.UnavailableReplicas == 0
}
