package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/rill"
)

// The keys of the credential: exactly one of them is there.
const (
	keyToken   = "token"
	keyWebhook = "webhookUrl"
)

// postMessage is where a message goes with a token. It is not in the
// config, so that a node cannot send its token elsewhere.
const postMessage = "https://slack.com/api/chat.postMessage"

// webhookHost is the host a webhook URL must name, so that the credential
// cannot be used to post data elsewhere.
const webhookHost = "hooks.slack.com"

// maxText is the characters of a text Slack keeps: it cuts a longer one,
// so the rill refuses it.
const maxText = 40_000

// payload is a message as Slack takes it.
type payload struct {
	Channel  string          `json:"channel,omitempty"`
	Text     string          `json:"text"`
	Blocks   json.RawMessage `json:"blocks,omitempty"`
	ThreadTS string          `json:"thread_ts,omitempty"`
}

// sender sends messages with one of the credential's keys.
type sender struct {
	dir, credential string
	key             string // keyToken or keyWebhook
	http            *http.Client
	retries         int
	retryWait       time.Duration
	scrub           *scrubber
	log             func(format string, args ...any)
}

// findKey is the key the credential has.
func findKey(dir, credential string) (string, error) {
	var found []string
	for _, k := range []string{keyToken, keyWebhook} {
		_, err := os.Stat(filepath.Join(dir, credential, k))
		if err == nil {
			found = append(found, k)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("credential file %s/%s: %v", credential, k, pathless(err))
		}
	}
	switch len(found) {
	case 0:
		return "", fmt.Errorf("credential %q has neither the key %s nor the key %s (does the node have the static credential %q?)",
			credential, keyToken, keyWebhook, credential)
	case 1:
		return found[0], nil
	}
	return "", fmt.Errorf("credential %q has both the key %s and the key %s: keep one of them", credential, keyToken, keyWebhook)
}

// secret reads the credential, for every try since the shim may rewrite
// it. Errors name the file, never its content.
func (s *sender) secret() (string, error) {
	name := s.credential + "/" + s.key
	b, err := os.ReadFile(filepath.Join(s.dir, s.credential, s.key))
	if err != nil {
		return "", fmt.Errorf("credential file %s: %v", name, pathless(err))
	}
	v := strings.TrimRight(string(b), "\r\n")
	if v == "" || strings.ContainsAny(v, "\r\n") {
		return "", fmt.Errorf("credential file %s is empty or holds more than one line", name)
	}
	if s.key == keyToken {
		if strings.ContainsFunc(v, func(r rune) bool { return r <= ' ' || r > '~' }) {
			return "", fmt.Errorf("credential file %s is not a Slack token: it has a space or a character that is not ASCII", name)
		}
		s.scrub.add(v)
		return v, nil
	}
	u, err := url.Parse(v)
	if err != nil || u.Scheme != "https" || u.Host != webhookHost || u.User != nil || strings.Trim(u.Path, "/") == "" {
		return "", fmt.Errorf("credential file %s is not a Slack webhook URL: it must be https://%s/...", name, webhookHost)
	}
	s.scrub.add(v)
	s.scrub.add(u.EscapedPath())
	if last := path.Base(u.EscapedPath()); len(last) >= 8 {
		s.scrub.add(last)
	}
	return v, nil
}

// send sends p until Slack accepts it, and returns the message's ts (with
// a token only).
func (s *sender) send(ctx context.Context, p payload) (string, error) {
	if n := utf8.RuneCountInString(p.Text); n > maxText {
		return "", fmt.Errorf("the text has %d characters, and Slack cuts a text at %d: send less text", n, maxText)
	}
	body, err := rill.Marshal(p)
	if err != nil {
		return "", err
	}
	wait := s.retryWait
	for attempt := 0; ; attempt++ {
		ts, retry, after, err := s.try(ctx, body)
		if err == nil {
			return ts, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if !retry || attempt == s.retries {
			return "", err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(retryWait(after, wait)):
		}
		wait = min(wait*2, maxRetryWait)
	}
}

// retryWait is how long to wait before the next try: what the header
// Retry-After asks for, bounded, or else.
func retryWait(after string, or time.Duration) time.Duration {
	if n, err := strconv.Atoi(after); err == nil && n >= 0 {
		return time.Duration(min(n, int(maxRetryAfter/time.Second))) * time.Second
	}
	return or
}

// try sends body once. After an error retry reports whether to try again:
// after 429, any 5xx, Slack's rate limit errors, and every error of the
// connection, a timeout included. Unlike the http rill's POST this also
// covers failures after which the message may have been posted: a second
// copy of one message is better than a failed node, which sends all its
// earlier messages again when it is restarted.
func (s *sender) try(ctx context.Context, body []byte) (ts string, retry bool, after string, err error) {
	secret, err := s.secret()
	if err != nil {
		return "", false, "", err
	}
	target := secret
	if s.key == keyToken {
		target = postMessage
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return "", false, "", urlless(err)
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	if s.key == keyToken {
		req.Header.Set("Authorization", "Bearer "+secret)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		if beforeConnection(err) {
			return "", true, "", fmt.Errorf("connecting to Slack: %w", urlless(err))
		}
		return "", true, "", fmt.Errorf("sending to Slack: %w%s", urlless(err), mayBePosted)
	}
	defer resp.Body.Close()
	after = resp.Header.Get("Retry-After")
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse))
	if err != nil {
		return "", true, after, fmt.Errorf("reading Slack's answer: %w%s", urlless(err), mayBePosted)
	}
	ok := resp.StatusCode >= 200 && resp.StatusCode <= 299
	var code, detail string
	if s.key == keyToken {
		var r struct {
			OK       bool   `json:"ok"`
			Error    string `json:"error"`
			TS       string `json:"ts"`
			Warning  string `json:"warning"`
			Metadata struct {
				Messages []string `json:"messages"`
			} `json:"response_metadata"`
		}
		parsed := json.Unmarshal(b, &r) == nil
		if ok && parsed && r.OK {
			if r.Warning != "" {
				s.log("Slack accepted the message with the warning %s", s.snippet(r.Warning))
			}
			return r.TS, false, "", nil
		}
		if parsed {
			code, detail = r.Error, strings.Join(r.Metadata.Messages, "; ")
		}
	} else {
		text := strings.TrimSpace(string(b))
		if ok && text == "ok" {
			return "", false, "", nil
		}
		code = text
	}
	if codeRE.MatchString(code) {
		retry = code == "ratelimited" || code == "rate_limited"
		if detail != "" {
			detail = ": " + s.snippet(detail)
		}
		if h := hints[code]; h != "" {
			detail += " (" + h + ")"
		}
	} else {
		code, detail = "", s.snippet(string(b))
	}
	switch st := resp.StatusCode; {
	case code != "" && ok:
		err = fmt.Errorf("Slack refused the message: %s%s", code, detail)
	case code != "":
		err = fmt.Errorf("Slack refused the message: HTTP %d %s%s", st, code, detail)
	case ok:
		err = fmt.Errorf("the answer is not one of Slack's: HTTP %d: %s%s", st, detail, mayBePosted)
	default:
		err = fmt.Errorf("Slack answered HTTP %d %s: %s", st, http.StatusText(st), detail)
	}
	switch st := resp.StatusCode; {
	case st == http.StatusTooManyRequests, st == http.StatusServiceUnavailable:
		retry = true
	case st >= 500:
		retry = true
		err = fmt.Errorf("%w%s", err, mayBePosted)
	}
	return "", retry, after, err
}

const mayBePosted = "; the message may have been posted"

var codeRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// hints say what to do about Slack's common error codes.
var hints = map[string]string{
	"channel_not_found":                 "check channel, best a channel ID, and invite the app to a private channel",
	"not_in_channel":                    "invite the app to the channel, or give it the scope chat:write.public",
	"is_archived":                       "the channel is archived",
	"channel_is_archived":               "the channel is archived",
	"invalid_auth":                      "the credential's token is wrong",
	"not_authed":                        "the credential's token is wrong",
	"token_revoked":                     "the token was revoked: install the app again and rotate the credential",
	"token_expired":                     "the token has expired: rotate the credential",
	"account_inactive":                  "the token's app or workspace is gone",
	"missing_scope":                     "give the app the scope chat:write and install it again",
	"not_allowed_token_type":            "use a bot token (xoxb-...)",
	"no_text":                           "the text is empty",
	"invalid_blocks":                    "blocks is not valid Block Kit",
	"invalid_blocks_format":             "blocks is not valid Block Kit",
	"msg_too_long":                      "the text is too long",
	"msg_blocks_too_long":               "the blocks are too long",
	"restricted_action":                 "a workspace setting keeps the app from posting there",
	"action_prohibited":                 "a workspace setting keeps the webhook from posting there",
	"invalid_payload":                   "the message is not one Slack takes: check blocks",
	"invalid_token":                     "the webhook URL is wrong or was revoked",
	"no_active_hooks":                   "the webhook is disabled: make a new one and rotate the credential",
	"no_service":                        "the webhook was removed or is disabled: make a new one and rotate the credential",
	"no_team":                           "the webhook URL is wrong or its workspace is gone",
	"ratelimited":                       "Slack takes about one message per second for a channel: use mode summary, or raise maxRetries",
	"rate_limited":                      "Slack takes about one message per second for a channel: use mode summary, or raise maxRetries",
	"posting_to_general_channel_denied": "a workspace setting keeps the webhook from posting to that channel",
}

// snippet is the start of text for a message, quoted. Secrets are taken out
// first, so that the cut leaves no part of one.
func (s *sender) snippet(text string) string {
	text = s.scrub.clean(text)
	if len(text) > errorSnippet {
		text = text[:errorSnippet]
	}
	return strconv.Quote(text)
}

// beforeConnection reports whether err happened before a connection to
// the server was made.
func beforeConnection(err error) bool {
	var dns *net.DNSError
	var op *net.OpError
	return errors.As(err, &dns) || errors.As(err, &op) && op.Op == "dial"
}

// urlless is err without the URL net/http puts in it.
func urlless(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// pathless is err without the path package os puts in it.
func pathless(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

// scrubber takes secrets out of a text before it is logged.
type scrubber struct{ secrets []string }

func (s *scrubber) add(secret string) {
	quoted := strconv.Quote(secret)
	for _, v := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret), quoted[1 : len(quoted)-1]} {
		if len(v) > 1 && !slices.Contains(s.secrets, v) {
			s.secrets = append(s.secrets, v)
		}
	}
	// Longest first: the webhook's path must not break its URL up.
	slices.SortFunc(s.secrets, func(a, b string) int { return len(b) - len(a) })
}

func (s *scrubber) clean(text string) string {
	for _, v := range s.secrets {
		text = strings.ReplaceAll(text, v, "[secret]")
	}
	return text
}
