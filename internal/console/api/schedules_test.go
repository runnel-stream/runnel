package api

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/schedule"
)

func TestSchedulePreview(t *testing.T) {
	e := start(t)
	e.clock = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC) // a Friday

	w := e.do("POST", "/api/schedules/preview", `{"cron":"0 9 * * 1-5","timeZone":"Europe/Berlin"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	got := decodeBody[struct {
		Times []string `json:"times"`
	}](t, w)
	require.Equal(t, []string{
		"2026-12-21T09:00:00+01:00",
		"2026-12-22T09:00:00+01:00",
		"2026-12-23T09:00:00+01:00",
		"2026-12-24T09:00:00+01:00",
		"2026-12-25T09:00:00+01:00",
	}, got.Times)

	// No time zone is UTC.
	w = e.do("POST", "/api/schedules/preview", `{"cron":"30 10 * * *"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	got = decodeBody[struct {
		Times []string `json:"times"`
	}](t, w)
	require.Len(t, got.Times, 5)
	require.Equal(t, "2026-12-18T10:30:00Z", got.Times[0])

	_, parseErr := schedule.Parse("@daily", "", e.clock)
	require.Error(t, parseErr)
	w = e.do("POST", "/api/schedules/preview", `{"cron":"@daily"}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Equal(t, parseErr.Error(), errorOf(t, w))

	w = e.do("POST", "/api/schedules/preview", `{"cron":"0 9 * * *","timeZone":"Mars/Base"}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Equal(t, `unknown time zone "Mars/Base"`, errorOf(t, w))

	w = e.do("POST", "/api/schedules/preview", `{"cron":"0 9 * * *","other":1}`)
	require.Equal(t, http.StatusBadRequest, w.Code, "unknown fields are refused")

	// Valid but for its size: whitespace inside the object, which the
	// decoder must read past to find the end.
	big := `{"cron":"0 9 * * *","timeZone":"UTC"` + strings.Repeat(" ", 5000) + `}`
	w = e.do("POST", "/api/schedules/preview", big)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "request body too large")
}
