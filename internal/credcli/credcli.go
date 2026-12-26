// Package credcli is `runnel credential`: it creates Credentials, rotates
// and deletes them, and lists them, with the user's kubeconfig directly
// (not through the console): a Credential, and its long-lived material as
// the Secret cred-<name> in runnel-credentials (package credential). The
// material is read from local files, written, and never printed or read
// back; a Credential a live Run froze is not deleted.
package credcli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"text/tabwriter"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/credential"
	"runnel.stream/runnel/internal/local"
	"runnel.stream/runnel/internal/names"
)

const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

const usage = `runnel credential manages the Credentials nodes get short-lived cloud
credentials from, with your kubeconfig, or with --local in the cluster of
runnel up. Values are read from files and never
printed; nothing reads them back.

  runnel credential create NAME --kind K --source T [--role-arn ARN]
      [--external-id ID] [--region R] [--service-account EMAIL]
      [--project P]... [--default-for P]... [--description TEXT]
      [--from-file key=path]...
  runnel credential rotate NAME --from-file key=path...
  runnel credential delete NAME
  runnel credential list

--kind is gcp, aws or static; --source is gcp-key (key.json), gcp-impersonate
(--service-account; key.json optional, else the broker's own identity),
aws-keys (accessKeyId and secretAccessKey), aws-assume-role (--role-arn, and
accessKeyId and secretAccessKey) or static (any keys). The material is kept
as the Secret cred-NAME in runnel-credentials; rotate replaces it whole.
delete is refused while a live Run uses the credential.

Flags:
`

// stringList is a repeatable flag.
type stringList []string

func (l *stringList) String() string     { return strings.Join(*l, ",") }
func (l *stringList) Set(v string) error { *l = append(*l, v); return nil }

type usageError struct{ msg string }

func (e *usageError) Error() string { return e.msg }

func usagef(format string, a ...any) error { return &usageError{fmt.Sprintf(format, a...)} }

// options are the flags of every subcommand; each uses its own.
type options struct {
	cluster             local.ClusterFlags
	kind, source        string
	roleARN, externalID string
	region, sa, desc    string
	projects, defaults  stringList
	files               stringList
}

func flags(o *options) *flag.FlagSet {
	fs := flag.NewFlagSet("runnel credential", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	o.cluster.Register(fs)
	fs.StringVar(&o.kind, "kind", "", "create: the kind, gcp, aws or static")
	fs.StringVar(&o.source, "source", "", "create: the source, gcp-key, gcp-impersonate, aws-keys, aws-assume-role or static")
	fs.StringVar(&o.roleARN, "role-arn", "", "create: the role aws-assume-role assumes")
	fs.StringVar(&o.externalID, "external-id", "", "create: the external id aws-assume-role presents, if the role asks for one")
	fs.StringVar(&o.region, "region", "", "create: the AWS region of the STS calls (default: the global endpoint)")
	fs.StringVar(&o.sa, "service-account", "", "create: the Google service account gcp-impersonate impersonates")
	fs.StringVar(&o.desc, "description", "", "create: what the credential is for")
	fs.Var(&o.projects, "project", "create: a project whose Runs may use it (repeat)")
	fs.Var(&o.defaults, "default-for", "create: a project, of --project, where it is the default for its kind (repeat)")
	fs.Var(&o.files, "from-file", "create, rotate: key=path, a key of the material and the file holding its value (repeat)")
	return fs
}

// Main runs `runnel credential args…` and returns the exit code.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	err := run(ctx, args, os.ReadFile, connect, stdout, stderr)
	var ue *usageError
	switch {
	case errors.Is(err, flag.ErrHelp):
		fmt.Fprint(stdout, usage)
		var o options
		fs := flags(&o)
		fs.SetOutput(stdout)
		fs.PrintDefaults()
		return exitOK
	case errors.As(err, &ue):
		fmt.Fprintf(stderr, "runnel credential: %s\nRun 'runnel credential --help' for usage.\n", ue.msg)
		return exitUsage
	case err != nil:
		fmt.Fprintf(stderr, "runnel credential: %v\n", err)
		return exitFailed
	}
	return exitOK
}

// connect is a client of the cluster o names; it says which on
// stderr.
func connect(o *options, stderr io.Writer) (client.Client, error) {
	target, err := o.cluster.Target()
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(stderr, "Context %s (cluster %s)\n", target.Name, target.Server)
	cfg, err := target.RESTConfig()
	if err != nil {
		return nil, err
	}
	cfg.WarningHandler = rest.NoWarnings{}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	return client.New(cfg, client.Options{Scheme: scheme})
}

type connectFunc func(*options, io.Writer) (client.Client, error)

func run(ctx context.Context, args []string, readFile func(string) ([]byte, error), conn connectFunc, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return usagef("give a command: create, rotate, delete or list")
	}
	cmd, args := args[0], args[1:]
	if cmd == "help" || cmd == "-h" || cmd == "-help" || cmd == "--help" {
		return flag.ErrHelp
	}
	if strings.HasPrefix(cmd, "-") {
		return usagef("give a command first: create, rotate, delete or list")
	}
	var o options
	fs := flags(&o)
	// NAME may come before the flags or after them.
	var rest []string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		rest, args = append(rest, args[0]), args[1:]
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usagef("%v", err)
	}
	if err := o.cluster.Check(); err != nil {
		return usagef("%v", err)
	}
	rest = append(rest, fs.Args()...)

	switch cmd {
	case "list":
		if len(rest) > 0 {
			return usagef("unexpected argument %q", rest[0])
		}
		c, err := conn(&o, stderr)
		if err != nil {
			return err
		}
		return list(ctx, c, stdout)
	case "create", "rotate", "delete":
	default:
		return usagef("unknown command %q", "credential "+cmd)
	}
	if len(rest) == 0 {
		return usagef("%s needs the credential's NAME", cmd)
	}
	if len(rest) > 1 {
		return usagef("unexpected argument %q", rest[1])
	}
	name := rest[0]
	if errs := validation.IsDNS1123Label(name); len(errs) > 0 {
		return usagef("credential name %q is not a DNS label: %s", name, strings.Join(errs, "; "))
	}
	files, err := parseFiles(o.files)
	if err != nil {
		return err
	}
	switch cmd {
	case "create":
		spec, err := o.spec(name, len(files) > 0)
		if err != nil {
			return err
		}
		if credential.NeedsMaterial(spec.Source.Type) && len(files) == 0 {
			return usagef("source %s needs its material: give --from-file key=path", spec.Source.Type)
		}
		values, err := readValues(files, readFile)
		if err != nil {
			return err
		}
		if len(files) > 0 {
			if err := credential.CheckMaterial(spec.Source.Type, values); err != nil {
				return err
			}
		}
		c, err := conn(&o, stderr)
		if err != nil {
			return err
		}
		return create(ctx, c, name, spec, values, stdout)
	case "rotate":
		if len(files) == 0 {
			return usagef("rotate needs the new material: give --from-file key=path")
		}
		values, err := readValues(files, readFile)
		if err != nil {
			return err
		}
		c, err := conn(&o, stderr)
		if err != nil {
			return err
		}
		return rotate(ctx, c, name, values, stdout)
	default: // delete
		c, err := conn(&o, stderr)
		if err != nil {
			return err
		}
		return remove(ctx, c, name, stdout)
	}
}

// spec is the Credential the create flags describe.
func (o *options) spec(name string, material bool) (v1alpha1.CredentialSpec, error) {
	if o.kind == "" {
		return v1alpha1.CredentialSpec{}, usagef("create needs --kind (gcp, aws or static)")
	}
	if o.source == "" {
		return v1alpha1.CredentialSpec{}, usagef("create needs --source (gcp-key, gcp-impersonate, aws-keys, aws-assume-role or static)")
	}
	spec := v1alpha1.CredentialSpec{Kind: o.kind, Projects: o.projects, DefaultFor: o.defaults, Description: o.desc,
		Source: v1alpha1.CredentialSource{Type: o.source, RoleARN: o.roleARN, ExternalID: o.externalID, Region: o.region, ServiceAccount: o.sa}}
	if credential.NeedsMaterial(o.source) || material {
		spec.SecretName = credential.SecretName(name)
	}
	return spec, nil
}

// parseFiles splits each key=path.
func parseFiles(specs []string) (map[string]string, error) {
	out := map[string]string{}
	for _, s := range specs {
		k, p, ok := strings.Cut(s, "=")
		if !ok || k == "" || p == "" {
			return nil, usagef("--from-file %q: give key=path", s)
		}
		if _, dup := out[k]; dup {
			return nil, usagef("--from-file: key %q given twice", k)
		}
		out[k] = p
	}
	return out, nil
}

// readValues reads each key's file, as its bytes. The error names the
// key and path, never the content.
func readValues(files map[string]string, readFile func(string) ([]byte, error)) (map[string][]byte, error) {
	values := make(map[string][]byte, len(files))
	for _, k := range slices.Sorted(maps.Keys(files)) {
		b, err := readFile(files[k])
		if err != nil {
			return nil, fmt.Errorf("--from-file %s=%s: %w", k, files[k], err)
		}
		values[k] = b
	}
	return values, nil
}

func keyList(values map[string][]byte) string {
	return strings.Join(slices.Sorted(maps.Keys(values)), ", ")
}

func create(ctx context.Context, c client.Client, name string, spec v1alpha1.CredentialSpec, values map[string][]byte, out io.Writer) error {
	cred := &v1alpha1.Credential{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
	if err := c.Create(ctx, cred); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("credential %s exists: rotate its material with runnel credential rotate, or delete it first", name)
		}
		return fmt.Errorf("create credential %s: %w", name, err)
	}
	fmt.Fprintf(out, "credential %s created (kind %s, source %s)\n", name, spec.Kind, spec.Source.Type)
	if spec.SecretName != "" {
		if err := credential.WriteSecret(ctx, c, credential.NewSecret(cred, values)); err != nil {
			return fmt.Errorf("credential %s created, but its material was not written (run runnel credential rotate %s): %w", name, name, err)
		}
		fmt.Fprintf(out, "material written as the Secret %s/%s (keys %s)\n", names.CredentialsNamespace, spec.SecretName, keyList(values))
	}
	if w := credential.Warning(cred); w != "" {
		fmt.Fprintf(out, "warning: %s\n", w)
	}
	return nil
}

func rotate(ctx context.Context, c client.Client, name string, values map[string][]byte, out io.Writer) error {
	var cred v1alpha1.Credential
	if err := c.Get(ctx, client.ObjectKey{Name: name}, &cred); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("credential %s does not exist", name)
		}
		return err
	}
	if err := credential.CheckMaterial(cred.Spec.Source.Type, values); err != nil {
		return fmt.Errorf("credential %s: %w", name, err)
	}
	secret := credential.NewSecret(&cred, values)
	if err := credential.WriteSecret(ctx, c, secret); err != nil {
		return fmt.Errorf("write the material of credential %s: %w", name, err)
	}
	if cred.Spec.SecretName != secret.Name {
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cur v1alpha1.Credential
			if err := c.Get(ctx, client.ObjectKey{Name: name}, &cur); err != nil {
				return err
			}
			cur.Spec.SecretName = secret.Name
			return c.Update(ctx, &cur)
		})
		if err != nil {
			return fmt.Errorf("material of credential %s written, but the credential was not pointed at it: %w", name, err)
		}
	}
	fmt.Fprintf(out, "material of credential %s replaced (keys %s)\n", name, keyList(values))
	return nil
}

func remove(ctx context.Context, c client.Client, name string, out io.Writer) error {
	var cred v1alpha1.Credential
	if err := c.Get(ctx, client.ObjectKey{Name: name}, &cred); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("credential %s does not exist", name)
		}
		return err
	}
	if err := credential.Delete(ctx, c, c, &cred); err != nil {
		return err
	}
	fmt.Fprintf(out, "credential %s deleted, with its material\n", name)
	return nil
}

func list(ctx context.Context, c client.Client, out io.Writer) error {
	var creds v1alpha1.CredentialList
	if err := c.List(ctx, &creds); err != nil {
		return err
	}
	slices.SortFunc(creds.Items, func(x, y v1alpha1.Credential) int { return strings.Compare(x.Name, y.Name) })
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tKIND\tSOURCE\tPROJECTS\tDEFAULT FOR\tLAST MINT\tLAST FAILURE")
	or := func(s string) string {
		if s == "" {
			return "-"
		}
		return s
	}
	var warnings []string
	for _, cr := range creds.Items {
		lastMint := ""
		if t := cr.Status.LastMint; t != nil {
			lastMint = t.UTC().Format("2006-01-02T15:04:05Z")
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", cr.Name, cr.Spec.Kind, cr.Spec.Source.Type,
			or(strings.Join(cr.Spec.Projects, ",")), or(strings.Join(cr.Spec.DefaultFor, ",")), or(lastMint), or(cr.Status.LastFailure))
		if w := credential.Warning(&cr); w != "" {
			warnings = append(warnings, fmt.Sprintf("warning: %s: %s", cr.Name, w))
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	for _, w := range warnings {
		fmt.Fprintln(out, w)
	}
	return nil
}
