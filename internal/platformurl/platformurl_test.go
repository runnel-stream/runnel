package platformurl

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBase(t *testing.T) {
	for raw, want := range map[string]string{
		"https://app.runnel.stream":       "https://app.runnel.stream",
		"https://app.runnel.stream/":      "https://app.runnel.stream",
		"https://app.runnel.stream:8443/": "https://app.runnel.stream:8443",
		"https://10.0.0.1":                "https://10.0.0.1",
		"http://127.0.0.1:9":              "http://127.0.0.1:9",
		"http://localhost:9":              "http://localhost:9",
		"http://[::1]:9":                  "http://[::1]:9",
	} {
		got, err := Base(raw)
		require.NoError(t, err, raw)
		require.Equal(t, want, got, raw)
	}
	for raw, want := range map[string]error{
		"":                                ErrScheme,
		"app.runnel.stream":               ErrScheme,
		"http://example.com":              ErrScheme,
		"ftp://x":                         ErrScheme,
		"https://":                        ErrScheme,
		"https:opaque":                    ErrScheme,
		"https://u:p@x":                   ErrUserInfo,
		"https://x?a=b":                   ErrQuery,
		"https://x?":                      ErrQuery,
		"https://x#f":                     ErrQuery,
		"https://x#":                      ErrQuery,
		"https://x/y":                     ErrPath,
		"https://x/agent/connect":         ErrPath,
		"https://x;y":                     ErrHost,
		"https://x'y":                     ErrHost,
		`https://x"y`:                     ErrHost,
		"https://x;frame-ancestors*":      ErrHost,
		"https://x*":                      ErrHost,
		"https://[fe80::1%25en0]":         ErrHost,
		"https://x%20y":                   ErrScheme, // url.Parse refuses it
		"https://app.runnel.stream:8443x": ErrScheme, // url.Parse refuses it
	} {
		_, err := Base(raw)
		require.ErrorIs(t, err, want, raw)
		require.NotContains(t, err.Error(), "p@", "user info is not echoed")
	}
}
