package install

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/registry"
	"runnel.stream/runnel/internal/rills"
)

//go:generate go run ./rillsgen/gen

// rillsJSON names the starter rills and the version of each that this CLI
// installs: a JSON object of name to version, generated from
// rills/*/descriptor.json by `go generate ./internal/install` (package
// rillsgen). TestStarterRillsFresh fails while it is stale.
//
//go:embed rills.json
var rillsJSON []byte

const (
	// StarterRegistry is the RillRegistry Install creates for the
	// starter rills.
	StarterRegistry = "starter"
	// StarterURL is where the starter rills are published.
	StarterURL = DefaultRegistry
)

// starterBasics are the starter rills Install installs; the others are
// listed in the registry, to be installed from the console.
var starterBasics = []string{"router", "devnull", "random", "inline", "mock"}

// rillResolver makes the resolver that reads the starter rills' images;
// tests replace it.
var rillResolver = func() registry.Resolver { return registry.New(registry.Options{}) }

// starterRills is the embedded name → version of the starter rills.
func starterRills() (map[string]string, error) {
	var m map[string]string
	if err := json.Unmarshal(rillsJSON, &m); err != nil {
		return nil, fmt.Errorf("embedded rills.json: %w", err)
	}
	for _, name := range starterBasics {
		if m[name] == "" {
			return nil, fmt.Errorf("embedded rills.json has no version of %s", name)
		}
	}
	return m, nil
}

// installRills creates or updates the RillRegistry starter (its
// repositories: every starter rill) and installs the basics at the
// versions this CLI embeds. The registry is written whatever happens
// after; a basic that cannot be installed (the registry unreachable, say)
// ends the step with one warning line and no error: Runnel itself is
// installed, and running `runnel install` again retries. Only a failure to
// write the RillRegistry is an error.
func installRills(ctx context.Context, cfg *rest.Config, out io.Writer) error {
	versions, err := starterRills()
	if err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return err
	}
	// Reading a registry's pull secret needs Secrets; the starter registry
	// has none, but rills.Install reads through the same client.
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	repos := slices.Sorted(maps.Keys(versions))
	reg, err := ensureStarterRegistry(ctx, c, repos)
	if err != nil {
		return err
	}
	if reg.Spec.URL != StarterURL {
		warnRills(out, fmt.Sprintf("registry %s exists with url %s, not %s", StarterRegistry, reg.Spec.URL, StarterURL))
		return nil
	}
	res := rillResolver()
	for _, name := range starterBasics {
		rl, err := rills.Install(ctx, c, res, StarterRegistry, name, versions[name])
		if err != nil {
			warnRills(out, err.Error())
			return nil
		}
		fmt.Fprintf(out, "installed rill %s@%s\n", rl.Name, versions[name])
	}
	return nil
}

// warnRills prints the one warning line of a starter-rill step that did
// not finish.
func warnRills(out io.Writer, reason string) {
	fmt.Fprintf(out, "starter rills not installed: %s; run 'runnel install' again later or install them from the console\n", reason)
}

// ensureStarterRegistry creates the RillRegistry starter, or adds repos to
// the repositories of the existing one (a newer CLI may know more starter
// rills), keeping the ones a user added and its other fields. One whose url is another is returned
// unchanged: the url is immutable, and the registry is not Runnel's.
func ensureStarterRegistry(ctx context.Context, c client.Client, repos []string) (*v1alpha1.RillRegistry, error) {
	reg := &v1alpha1.RillRegistry{}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		err := c.Get(ctx, types.NamespacedName{Name: StarterRegistry}, reg)
		switch {
		case apierrors.IsNotFound(err):
			reg = &v1alpha1.RillRegistry{
				ObjectMeta: metav1.ObjectMeta{Name: StarterRegistry},
				Spec:       v1alpha1.RillRegistrySpec{URL: StarterURL, Repositories: repos},
			}
			err = c.Create(ctx, reg)
			if apierrors.IsAlreadyExists(err) {
				return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("rillregistries").GroupResource(), StarterRegistry, err)
			}
			return err
		case err != nil:
			return err
		case reg.Spec.URL != StarterURL:
			return nil
		}
		union := slices.Sorted(slices.Values(append(slices.Clone(reg.Spec.Repositories), repos...)))
		union = slices.Compact(union)
		if slices.Equal(reg.Spec.Repositories, union) {
			return nil
		}
		reg.Spec.Repositories = union
		return c.Update(ctx, reg)
	})
	if err != nil {
		return nil, fmt.Errorf("write RillRegistry %s: %w", StarterRegistry, err)
	}
	return reg, nil
}
