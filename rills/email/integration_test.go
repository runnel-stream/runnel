//go:build email_integration

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// TestRealSMTP sends to a mail catcher with Mailpit's HTTP API and reads the
// emails back:
//
//	RUNNEL_EMAIL_TEST_SMTP=127.0.0.1:1025 RUNNEL_EMAIL_TEST_API=http://127.0.0.1:8025 \
//	  go test -tags email_integration -run TestRealSMTP -count=1 -v ./rills/email
func TestRealSMTP(t *testing.T) {
	smtpAddr, api := os.Getenv("RUNNEL_EMAIL_TEST_SMTP"), strings.TrimRight(os.Getenv("RUNNEL_EMAIL_TEST_API"), "/")
	if smtpAddr == "" || api == "" {
		t.Skip("RUNNEL_EMAIL_TEST_SMTP and RUNNEL_EMAIL_TEST_API are not set")
	}
	client := &http.Client{Timeout: 30 * time.Second}
	read := func(path string) []byte {
		t.Helper()
		resp, err := client.Get(api + path)
		must(t, err)
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		must(t, err)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s: %s: %s", path, resp.Status, b)
		}
		return b
	}
	type address struct{ Name, Address string }
	type message struct {
		ID, MessageID, Subject, Text, HTML string
		From                               address
		To, Cc, Bcc                        []address
		Attachments                        []struct{ PartID, FileName, ContentType string }
	}
	// find is the one email with this Message-ID, as the catcher read it.
	find := func(id string) message {
		t.Helper()
		// The list gives only a count of attachments, so it has its own type.
		var list struct {
			Messages []struct{ ID, MessageID string }
		}
		must(t, json.Unmarshal(read("/api/v1/messages?limit=500"), &list))
		var found []string
		for _, m := range list.Messages {
			if strings.Trim(m.MessageID, "<>") == id {
				found = append(found, m.ID)
			}
		}
		if len(found) != 1 {
			t.Fatalf("%d emails with the Message-ID %s among %d", len(found), id, len(list.Messages))
		}
		var m message
		must(t, json.Unmarshal(read("/api/v1/message/"+found[0]), &m))
		return m
	}
	same := func(what, got, want string) {
		t.Helper()
		if strings.TrimSpace(strings.ReplaceAll(got, "\r\n", "\n")) != want {
			t.Errorf("%s %q, want %q", what, got, want)
		}
	}
	f := &fakeSMTP{addr: smtpAddr} // its address only, for conf
	work := fmt.Sprintf("it-%d", time.Now().UnixNano())

	in := `{"n":1,"name":"Lee, Ann","mail":"ann@example.com"}` + "\n" + `{"n":2,"name":"Zoë","mail":"zoe@example.com"}` + "\n"
	r := runEmail(t, options{workID: work}, conf(f, obj{"to": []string{"{{name}} <{{mail}}>"}, "cc": []string{"boss@example.com"}, "bcc": []string{"log@example.com"},
		"subject": "Order {{n}} – привіт", "text": ".\nDear {{name}}"}), strings.NewReader(in))
	if r.code != 0 || r.out != in {
		t.Fatalf("each: %+v", r)
	}
	for i, to := range []address{{"Lee, Ann", "ann@example.com"}, {"Zoë", "zoe@example.com"}} {
		m := find(fmt.Sprintf("runnel.%s.%d@example.com", work, i+1))
		same("subject", m.Subject, fmt.Sprintf("Order %d – привіт", i+1))
		same("text", m.Text, ".\nDear "+to.Name)
		if m.From != (address{"Shop", "shop@example.com"}) || len(m.To) != 1 || m.To[0] != to || len(m.Cc) != 1 || m.Cc[0].Address != "boss@example.com" {
			t.Errorf("from %v, to %v, cc %v", m.From, m.To, m.Cc)
		}
		// Mailpit fills Bcc from the envelope.
		t.Logf("bcc as the catcher shows it: %v", m.Bcc)
	}

	r = runEmail(t, options{workID: work}, conf(f, obj{"mode": "summary", "subject": "{{count}} rows", "text": "last {{last.n}}", "html": "<p>first <b>{{first.name}}</b></p>",
		"attachRows": obj{"filename": "звіт.csv", "format": "csv"}}), strings.NewReader(in))
	if r.code != 0 || r.out != in {
		t.Fatalf("summary: %+v", r)
	}
	m := find("runnel." + work + ".summary@example.com")
	same("subject", m.Subject, "2 rows")
	same("text", m.Text, "last 2")
	same("html", m.HTML, "<p>first <b>Lee, Ann</b></p>")
	if len(m.To) != 1 || m.To[0].Address != "ann@example.com" {
		t.Errorf("to %v", m.To)
	}
	if len(m.Attachments) != 1 || m.Attachments[0].FileName != "звіт.csv" || !strings.HasPrefix(m.Attachments[0].ContentType, "text/csv") {
		t.Fatalf("attachments %+v", m.Attachments)
	}
	same("attachment", string(read("/api/v1/message/"+m.ID+"/part/"+m.Attachments[0].PartID)),
		"\"n\",\"name\",\"mail\"\n1,\"Lee, Ann\",\"ann@example.com\"\n2,\"Zoë\",\"zoe@example.com\"")
}
