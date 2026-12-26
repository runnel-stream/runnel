package install

// The platform connection: `runnel install --platform URL --platform-token T`
// trades a one-time enrolment token for the cluster's name and credential at
// the platform and stores them, with the platform's URL, in the Secret
// names.PlatformSecret, which the console's connector reads.
// --platform-disconnect deletes that Secret. Neither the token nor the
// credential is ever printed, logged or put in a URL.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/platformurl"
)

const (
	// enrolTimeout bounds the enrolment request.
	enrolTimeout = 30 * time.Second
	// maxEnrolAnswer bounds the enrolment answer read.
	maxEnrolAnswer = 64 << 10
	// maxRefusalBody is how much of a refusal's body the error quotes.
	maxRefusalBody = 200
)

// clusterRE is a cluster name the platform may return: a DNS label.
var clusterRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func validCluster(s string) bool { return clusterRE.MatchString(s) }

// validToken reports whether s can go in a header: printable ASCII, no
// spaces.
func validToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

// platformBase checks a --platform URL and returns it as scheme://host.
// Errors never quote the URL: it could carry user info.
func platformBase(raw string) (string, error) {
	base, err := platformurl.Base(raw)
	if err != nil {
		return "", fmt.Errorf("--platform %w", err)
	}
	return base, nil
}

// validatePlatform checks the platform flags; part of Validate.
func (o *Options) validatePlatform() error {
	if o.PlatformDisconnect && (o.PlatformURL != "" || o.PlatformToken != "") {
		return errors.New("--platform-disconnect goes without --platform and --platform-token")
	}
	if (o.PlatformURL == "") != (o.PlatformToken == "") {
		return errors.New("--platform and --platform-token go together")
	}
	if o.PlatformURL == "" {
		return nil
	}
	if _, err := platformBase(o.PlatformURL); err != nil {
		return err
	}
	if !validToken(o.PlatformToken) {
		return errors.New("--platform-token is not a token: printable characters, no spaces")
	}
	return nil
}

// configurePlatform carries out the platform flags of o against the Secret
// names.PlatformSecret in the system namespace, which must exist: it
// deletes the Secret (PlatformDisconnect), replaces it with a new
// enrolment (PlatformToken), or else reports the platform it names, if
// any. httpc nil is a client with a 30 s timeout. A failed enrolment
// leaves the Secret as it was.
func configurePlatform(ctx context.Context, kube kubernetes.Interface, o Options, httpc *http.Client, out io.Writer) error {
	ns := names.SystemNamespace
	secrets := kube.CoreV1().Secrets(ns)
	switch {
	case o.PlatformDisconnect:
		err := secrets.Delete(ctx, names.PlatformSecret, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete Secret %s/%s: %w", ns, names.PlatformSecret, err)
		}
		fmt.Fprintln(out, "disconnected from the platform")
		return nil

	case o.PlatformToken != "":
		base, err := platformBase(o.PlatformURL)
		if err != nil {
			return err
		}
		if httpc == nil {
			httpc = &http.Client{Timeout: enrolTimeout}
		}
		cluster, credential, err := enrol(ctx, httpc, base, o.PlatformToken, o.Version)
		var refused *refusal
		if errors.As(err, &refused) && refused.status == http.StatusUnauthorized {
			if prev, perr := secrets.Get(ctx, names.PlatformSecret, metav1.GetOptions{}); perr == nil {
				if pbase, pcluster, ok := connectedTo(prev); ok && pbase == base {
					return fmt.Errorf("%w; the cluster is already connected to %s as %s; this token was probably used by an earlier run",
						err, pbase, pcluster)
				}
			}
		}
		if err != nil {
			return err
		}
		data := map[string][]byte{
			names.PlatformKeyURL:        []byte(base),
			names.PlatformKeyCluster:    []byte(cluster),
			names.PlatformKeyCredential: []byte(credential),
		}
		err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
			cur, err := secrets.Get(ctx, names.PlatformSecret, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				_, err = secrets.Create(ctx, &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name: names.PlatformSecret, Namespace: ns,
						Labels: map[string]string{partOfLabel: names.Product},
					},
					Type: corev1.SecretTypeOpaque,
					Data: data,
				}, metav1.CreateOptions{FieldManager: fieldManager})
				return err
			}
			if err != nil {
				return err
			}
			if cur.Labels == nil {
				cur.Labels = map[string]string{}
			}
			cur.Labels[partOfLabel] = names.Product
			cur.Data, cur.StringData = data, nil
			_, err = secrets.Update(ctx, cur, metav1.UpdateOptions{FieldManager: fieldManager})
			return err
		})
		if err != nil {
			return fmt.Errorf("write Secret %s/%s: %w (the platform enrolled the cluster, so the enrolment token is now used: enrol again with a new --platform-token)",
				ns, names.PlatformSecret, err)
		}
		fmt.Fprintf(out, "connected to platform %s as cluster %s\n", base, cluster)
		return nil

	default:
		s, err := secrets.Get(ctx, names.PlatformSecret, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read Secret %s/%s: %w", ns, names.PlatformSecret, err)
		}
		reportPlatform(out, s)
		return nil
	}
}

// reportPlatform prints the platform and cluster the Secret s names, or
// that it is malformed; it never prints the credential, nor a value that
// does not pass the checks.
func reportPlatform(out io.Writer, s *corev1.Secret) {
	base, cluster, ok := connectedTo(s)
	if !ok {
		fmt.Fprintf(out, "the Secret %s/%s is malformed: enrol again with --platform and --platform-token, or remove it with --platform-disconnect\n",
			names.SystemNamespace, names.PlatformSecret)
		return
	}
	fmt.Fprintf(out, "connected to platform %s as cluster %s\n", base, cluster)
}

// connectedTo is the platform and cluster the Secret s names, ok only when
// both pass the checks and it holds a credential.
func connectedTo(s *corev1.Secret) (base, cluster string, ok bool) {
	base, err := platformBase(string(s.Data[names.PlatformKeyURL]))
	cluster = string(s.Data[names.PlatformKeyCluster])
	if err != nil || !validCluster(cluster) || len(s.Data[names.PlatformKeyCredential]) == 0 {
		return "", "", false
	}
	return base, cluster, true
}

// refusal is an enrolment the platform answered with another status than
// 200.
type refusal struct {
	status int
	msg    string
}

func (r *refusal) Error() string { return r.msg }

// enrol trades token for the cluster's name and credential at the platform
// base (scheme://host). Redirects are not followed: the token goes to base
// only.
func enrol(ctx context.Context, httpc *http.Client, base, token, version string) (cluster, credential string, err error) {
	ctx, cancel := context.WithTimeout(ctx, enrolTimeout)
	defer cancel()
	c := *httpc
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+names.PlatformEnrolPath, strings.NewReader("{}"))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(names.HeaderConsoleVersion, version)
	resp, err := c.Do(req)
	if err != nil {
		// A *url.Error names the method and the URL, neither secret.
		return "", "", fmt.Errorf("enrol with the platform: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxEnrolAnswer))
	if err != nil {
		return "", "", fmt.Errorf("read the platform's answer: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", &refusal{status: resp.StatusCode, msg: fmt.Sprintf("platform refused the enrolment token: %s %s",
			strconv.Itoa(resp.StatusCode)+" "+http.StatusText(resp.StatusCode), quoteRefusal(body, token))}
	}
	var a struct {
		Cluster    string `json:"cluster"`
		Credential string `json:"credential"`
	}
	if err := json.Unmarshal(body, &a); err != nil {
		return "", "", errors.New("read the platform's answer: not the expected JSON")
	}
	cluster, credential = strings.TrimSpace(a.Cluster), strings.TrimSpace(a.Credential)
	if credential == "" {
		return "", "", errors.New("the platform's answer has no credential")
	}
	if !validToken(credential) {
		return "", "", errors.New("the platform's answer has a credential that cannot go in a header")
	}
	if !validCluster(cluster) {
		return "", "", errors.New("the platform's answer is not a cluster name (lowercase letters, digits and hyphens, at most 63)")
	}
	return cluster, credential, nil
}

// quoteRefusal is the first bytes of a refusal's body, printable, with the
// token blanked should the platform echo it.
func quoteRefusal(body []byte, token string) string {
	body = bytes.ReplaceAll(body, []byte(token), []byte("[token]"))
	if len(body) > maxRefusalBody {
		body = body[:maxRefusalBody]
	}
	s := strings.Map(func(r rune) rune {
		if r == utf8.RuneError || r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) {
			return '?'
		}
		return r
	}, string(body))
	return strings.TrimSpace(s)
}
