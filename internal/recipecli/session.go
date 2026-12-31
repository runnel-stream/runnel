package recipecli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"runnel.stream/runnel/internal/local"
)

// Session is a connection to a cluster's console for the commands that
// start a Run of their own: the sample of `runnel up` and `runnel demo`.
type Session struct {
	c    *Client
	stop func()
}

// Open reaches the console of the cluster the flags name.
func Open(ctx context.Context, cluster local.ClusterFlags, stderr io.Writer) (*Session, error) {
	c, stop, err := connect(ctx, &options{cluster: cluster}, stderr)
	if err != nil {
		return nil, err
	}
	return &Session{c: c, stop: stop}, nil
}

// Close ends the connection.
func (s *Session) Close() { s.stop() }

// Projects is how many projects the cluster has.
func (s *Session) Projects(ctx context.Context) (int, error) {
	code, body, err := s.c.call(ctx, http.MethodGet, "/api/projects", nil)
	if err != nil {
		return 0, err
	}
	if code != http.StatusOK {
		return 0, errors.New(apiMessage(code, body))
	}
	var projects []json.RawMessage
	if err := json.Unmarshal(body, &projects); err != nil {
		return 0, fmt.Errorf("the console's list of projects: %w", err)
	}
	return len(projects), nil
}

// StartRecipe applies the built-in recipe name to the environment, with
// each of sets (NODE.FIELD=VALUE) over it, and starts a Run of its
// Pipeline. The project, the environment and the rills are made or
// installed when they are missing. It returns the Pipeline's and the Run's
// names once the Run exists, without waiting for it to end.
func (s *Session) StartRecipe(ctx context.Context, name, project, env string, sets []string, stdout io.Writer) (pipeline, run string, err error) {
	r, err := named(name)
	if err != nil {
		return "", "", err
	}
	objs, err := objects(r, false)
	if err != nil {
		return "", "", err
	}
	if err := applySets(objs, sets); err != nil {
		return "", "", err
	}
	if len(objs) == 0 || objs[0].Kind != "Pipeline" {
		return "", "", fmt.Errorf("the recipe %s has no pipeline", name)
	}
	run, err = s.start(ctx, project, env, objs[0], r.Rills, stdout)
	return objs[0].Name, run, err
}

// StartPipeline is StartRecipe for a Pipeline object that is no recipe:
// spec is the object, rills the name@version of each rill it names.
func (s *Session) StartPipeline(ctx context.Context, project, env, name string, spec map[string]any, rills []string, stdout io.Writer) (run string, err error) {
	return s.start(ctx, project, env, object{Kind: "Pipeline", Name: name, JSON: spec}, rills, stdout)
}

func (s *Session) start(ctx context.Context, project, env string, pipeline object, rills []string, stdout io.Writer) (string, error) {
	o := &options{project: project, env: env, create: true, rills: true}
	envPath := envPathOf(project, env)
	if err := ensureEnv(ctx, s.c, envPath, o, stdout); err != nil {
		return "", err
	}
	if err := ensureRills(ctx, s.c, rills, true, stdout); err != nil {
		return "", err
	}
	res, err := put(ctx, s.c, envPath, pipeline, true)
	if err != nil {
		return "", err
	}
	if res.Valid != nil && !*res.Valid {
		return "", fmt.Errorf("the pipeline %s is not valid: %s", pipeline.Name, res.ValidMessage)
	}
	return postRun(ctx, s.c, envPath, pipeline.Name, nil)
}

// NodeState is one node of a Run as the console tells it.
type NodeState struct {
	ID       string `json:"id"`
	Phase    string `json:"phase"`
	Attempt  int    `json:"attempt"`
	Restarts int    `json:"restarts"`
	Ports    []struct {
		Name  string `json:"name"`
		Bytes int64  `json:"bytes"`
	} `json:"ports"`
}

// Wrote is the number of bytes the node wrote on all its ports.
func (n NodeState) Wrote() int64 {
	var b int64
	for _, p := range n.Ports {
		b += p.Bytes
	}
	return b
}

// RunState is a Run as the console tells it.
type RunState struct {
	Phase     string      `json:"phase"`
	Message   string      `json:"message"`
	Namespace string      `json:"namespace"`
	Nodes     []NodeState `json:"nodes"`
}

// Ended says whether the Run is over.
func (r RunState) Ended() bool {
	return r.Phase == "succeeded" || r.Phase == "failed" || r.Phase == "cancelled"
}

// Node is the node of that id; the zero value when the Run has none yet.
func (r RunState) Node(id string) NodeState {
	for _, n := range r.Nodes {
		if n.ID == id {
			return n
		}
	}
	return NodeState{}
}

// Run reads a Run. found is false while the console does not know it yet,
// which is so for a moment after its start.
func (s *Session) Run(ctx context.Context, project, env, run string) (state RunState, found bool, err error) {
	code, body, err := s.c.call(ctx, http.MethodGet, envPathOf(project, env)+"/runs/"+url.PathEscape(run), nil)
	switch {
	case err != nil:
		return state, false, err
	case code == http.StatusNotFound:
		return state, false, nil
	case code != http.StatusOK:
		return state, false, errors.New(apiMessage(code, body))
	}
	if err := json.Unmarshal(body, &state); err != nil {
		return state, false, fmt.Errorf("the console's answer: %w", err)
	}
	return state, true, nil
}

// Stream is everything a node of a Run wrote on a port, at most 4 MiB.
func (s *Session) Stream(ctx context.Context, project, env, run, node, port string) ([]byte, error) {
	path := fmt.Sprintf("%s/runs/%s/streams/%s/%s/download", envPathOf(project, env), url.PathEscape(run), url.PathEscape(node), url.PathEscape(port))
	code, body, err := s.c.call(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, errors.New(apiMessage(code, body))
	}
	return body, nil
}

func envPathOf(project, env string) string {
	return "/api/envs/" + url.PathEscape(project) + "/" + url.PathEscape(env)
}

// postRun starts a Run of the pipeline and returns its name.
func postRun(ctx context.Context, c *Client, envPath, pipeline string, runParams map[string]any) (string, error) {
	body := map[string]any{"pipeline": pipeline}
	if runParams != nil {
		body["params"] = runParams
	}
	code, answer, err := c.call(ctx, http.MethodPost, envPath+"/runs", body)
	if err != nil {
		return "", err
	}
	var started struct {
		Name string `json:"name"`
	}
	if code != http.StatusCreated || json.Unmarshal(answer, &started) != nil || started.Name == "" {
		return "", fmt.Errorf("starting a Run: %s", apiMessage(code, answer))
	}
	return started.Name, nil
}
