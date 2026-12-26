// Package rills finds rills in a registry: images whose config carries the
// Runnel descriptor label. A scan reads manifests, configs and labels
// only; it never pulls a layer or runs an image.
package rills

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/registry"
)

const (
	defaultConcurrency = 10
	maxConcurrency     = 50
	defaultTimeout     = 60 * time.Second
)

// Candidate is one image a scan read, or a repository it could not read a
// version of. Problem is empty for a rill; otherwise it says why the image
// is not one ("no semver tags", "no ... label", an invalid label naming
// the field, a registry error), and Descriptor is nil.
type Candidate struct {
	Repository string // relative to the registry URL, as spec.repositories names it
	Tag        string // as tagged; empty when the repository has no semver tag
	Version    string // the tag without build metadata
	Image      string // repo@sha256:…, the registry URL's repository pinned
	Entrypoint []string
	Cmd        []string
	Descriptor *pipeline.Descriptor
	Size       int64 // compressed bytes the manifest declares
	Problem    string
}

// Progress reports one repository done. Tags is how many tags it has;
// Err is set when the tags could not be listed or an image not read.
type Progress struct {
	Repository string
	Tags       int
	Elapsed    time.Duration
	Err        string
}

// ScanOptions tune Scan. Zero values select the defaults.
type ScanOptions struct {
	// Concurrency bounds the registry requests in flight; default 10, at
	// most 50.
	Concurrency int
	// AllTags reads every semver tag, not only the newest.
	AllTags bool
	// Timeout bounds listing one repository's tags, and reading one image;
	// default 60s.
	Timeout time.Duration
}

// PlainHTTP returns ctx allowing the resolver plain HTTP to the host of
// reg's URL when reg is marked insecure; otherwise ctx itself, under which
// every request goes over HTTPS.
func PlainHTTP(ctx context.Context, reg v1alpha1.RillRegistrySpec) context.Context {
	if !reg.Insecure {
		return ctx
	}
	return registry.WithPlainHTTP(ctx, URLHost(reg.URL))
}

// Scan lists the repositories of reg (spec.repositories when set, else the
// registry's catalog), skips spec.hidden, lists each repository's tags and
// reads the newest semver tag's manifest, config and descriptor label (all
// semver tags with AllTags). pullSecret is the registry's
// .dockerconfigjson, or nil. Plain HTTP is used only when reg is marked
// insecure.
//
// Only a failure to list the repositories fails the scan; anything wrong
// with one repository is its Candidate's Problem. Candidates come sorted by
// repository, newest version first. progress, when not nil, is called once
// per repository as it finishes, never concurrently.
func Scan(ctx context.Context, res registry.Resolver, reg v1alpha1.RillRegistrySpec, pullSecret []byte, opt ScanOptions, progress func(Progress)) ([]Candidate, error) {
	if opt.Concurrency <= 0 {
		opt.Concurrency = defaultConcurrency
	}
	opt.Concurrency = min(opt.Concurrency, maxConcurrency)
	if opt.Timeout <= 0 {
		opt.Timeout = defaultTimeout
	}
	base := strings.TrimSuffix(reg.URL, "/")
	ctx = PlainHTTP(ctx, reg)

	repos := slices.Clone(reg.Repositories)
	if len(repos) == 0 {
		listed, err := res.Repositories(ctx, base, pullSecret)
		if err != nil {
			return nil, err
		}
		repos = listed
	}
	repos = slices.DeleteFunc(repos, func(r string) bool { return slices.Contains(reg.Hidden, r) })
	slices.Sort(repos)
	repos = slices.Compact(repos)

	s := &scanner{
		res: res, base: base, secret: pullSecret, opt: opt,
		sem: make(chan struct{}, opt.Concurrency),
	}
	if progress != nil {
		var mu sync.Mutex
		s.progress = func(p Progress) {
			mu.Lock()
			defer mu.Unlock()
			progress(p)
		}
	}

	results := make([][]Candidate, len(repos))
	var g errgroup.Group
	g.SetLimit(opt.Concurrency)
	for i, repo := range repos {
		g.Go(func() error {
			results[i] = s.repo(ctx, repo)
			return nil
		})
	}
	_ = g.Wait()
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("scan of %s: %w", base, err)
	}
	var out []Candidate
	for _, r := range results {
		out = append(out, r...)
	}
	return out, nil
}

type scanner struct {
	res      registry.Resolver
	base     string
	secret   []byte
	opt      ScanOptions
	sem      chan struct{} // one slot per registry request in flight
	progress func(Progress)
}

// call runs f holding a request slot, under the per-request timeout.
func (s *scanner) call(ctx context.Context, f func(context.Context) error) error {
	select {
	case s.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.sem }()
	ctx, cancel := context.WithTimeout(ctx, s.opt.Timeout)
	defer cancel()
	return f(ctx)
}

// repo scans one repository and reports its progress.
func (s *scanner) repo(ctx context.Context, repo string) []Candidate {
	start := time.Now()
	p := Progress{Repository: repo}
	defer func() {
		if s.progress != nil {
			p.Elapsed = time.Since(start)
			s.progress(p)
		}
	}()

	if !ValidRepo(repo) {
		p.Err = fmt.Sprintf("repository %q is not a valid repository name", repo)
		return []Candidate{{Repository: repo, Problem: p.Err}}
	}
	full := s.base + "/" + repo
	var tags []string
	err := s.call(ctx, func(ctx context.Context) error {
		var err error
		tags, err = s.res.Tags(ctx, full, s.secret)
		return err
	})
	if err != nil {
		p.Err = err.Error()
		return []Candidate{{Repository: repo, Problem: p.Err}}
	}
	p.Tags = len(tags)

	versions := semverTags(tags)
	if len(versions) == 0 {
		return []Candidate{{Repository: repo, Problem: "no semver tags"}}
	}
	if !s.opt.AllTags {
		versions = versions[:1]
	}

	out := make([]Candidate, len(versions))
	var g errgroup.Group
	g.SetLimit(s.opt.Concurrency)
	for i, v := range versions {
		g.Go(func() error {
			out[i] = s.image(ctx, repo, full, v)
			return nil
		})
	}
	_ = g.Wait()
	for _, c := range out {
		if c.Problem != "" && c.Image == "" && p.Err == "" {
			p.Err = c.Problem // the image could not be read
		}
	}
	return out
}

// image reads one tag's manifest, config and label.
func (s *scanner) image(ctx context.Context, repo, full string, v taggedVersion) Candidate {
	c := Candidate{Repository: repo, Tag: v.tag, Version: v.Raw}
	var info *pipeline.ImageInfo
	err := s.call(ctx, func(ctx context.Context) error {
		var err error
		info, err = s.res.Resolve(ctx, full+":"+v.tag, secretList(s.secret))
		return err
	})
	var de *registry.DescriptorError
	switch {
	case errors.As(err, &de):
		c.Problem = fmt.Sprintf("%s:%s: %v", repo, v.tag, de.Err)
		return c
	case err != nil:
		c.Problem = err.Error()
		return c
	}
	c.Image = info.Pinned
	c.Entrypoint = info.Entrypoint
	c.Cmd = info.Cmd
	c.Size = info.Size
	c.Descriptor = info.Descriptor
	if c.Descriptor == nil {
		c.Problem = fmt.Sprintf("no %s label", names.DescriptorLabel)
	}
	return c
}

type taggedVersion struct {
	Version
	tag string
}

// semverTags returns the semver tags, newest first; tags of equal
// precedence (v1.0.0 and 1.0.0) are ordered by their text.
func semverTags(tags []string) []taggedVersion {
	var out []taggedVersion
	seen := map[string]bool{}
	for _, t := range tags {
		if seen[t] {
			continue
		}
		seen[t] = true
		if v, ok := ParseVersion(t); ok {
			out = append(out, taggedVersion{Version: v, tag: t})
		}
	}
	slices.SortFunc(out, func(a, b taggedVersion) int {
		switch {
		case b.Less(a.Version):
			return -1
		case a.Less(b.Version):
			return 1
		}
		return strings.Compare(a.tag, b.tag)
	})
	return out
}

// ValidRepo refuses repository names that would step outside the registry URL's path:
// empty, absolute, or with empty, "." or ".." segments.
func ValidRepo(repo string) bool {
	if repo == "" {
		return false
	}
	for _, seg := range strings.Split(repo, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func secretList(pullSecret []byte) [][]byte {
	if len(pullSecret) == 0 {
		return nil
	}
	return [][]byte{pullSecret}
}
