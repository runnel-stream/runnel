package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
)

type priceListJSON struct {
	Currency string                  `json:"currency"`
	Machines []v1alpha1.MachinePrice `json:"machines"`
	Revision string                  `json:"revision"`
}

const spotPrices = `{"currency":"USD","machines":[
 {"name":"spot-cpu","nodeSelector":{"cloud.google.com/gke-spot":"true"},"perHour":"0.031"},
 {"name":"general","nodeSelector":{"cloud.google.com/gke-nodepool":"pool-2"},"perHour":"0.017","shared":true}]}`

// putPrices PUTs body with If-Match ifMatch ("" sends none).
func (e *env) putPrices(body, ifMatch string) (int, priceListJSON, string) {
	e.t.Helper()
	h := map[string]string{}
	if ifMatch != "" {
		h["If-Match"] = ifMatch
	}
	w := e.doWith("PUT", "/api/pricelist", body, h)
	var v priceListJSON
	if w.Code < 300 {
		v = decodeBody[priceListJSON](e.t, w)
		require.Equal(e.t, `"`+v.Revision+`"`, w.Header().Get("ETag"))
	}
	return w.Code, v, w.Body.String()
}

func TestPriceListGetAbsent(t *testing.T) {
	e := start(t)
	w := e.do("GET", "/api/pricelist", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.JSONEq(t, `{"currency":"","machines":[],"revision":""}`, w.Body.String())
}

func TestPriceListPutCreatesThenNeedsIfMatch(t *testing.T) {
	e := start(t)
	// Created without If-Match.
	code, v, body := e.putPrices(spotPrices, "")
	require.Equal(t, http.StatusCreated, code, body)
	require.Equal(t, "USD", v.Currency)
	require.Len(t, v.Machines, 2)
	require.True(t, v.Machines[1].Shared)
	require.NotEmpty(t, v.Revision)
	var pl v1alpha1.PriceList
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: "default"}, &pl))
	require.Equal(t, "0.031", pl.Spec.Machines[0].PerHour)

	w := e.do("GET", "/api/pricelist", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	got := decodeBody[priceListJSON](t, w)
	require.Equal(t, v, got)
	require.Equal(t, `"`+v.Revision+`"`, w.Header().Get("ETag"))

	// Once it exists, a write must say which revision it changes.
	code, _, body = e.putPrices(spotPrices, "")
	require.Equal(t, http.StatusPreconditionRequired, code, body)
	require.Contains(t, body, v.Revision)

	// With the revision read: written, and a new revision.
	code, v2, body := e.putPrices(`{"currency":"EUR","machines":[]}`, `"`+v.Revision+`"`)
	require.Equal(t, http.StatusOK, code, body)
	require.Equal(t, "EUR", v2.Currency)
	require.Empty(t, v2.Machines)
	require.NotEqual(t, v.Revision, v2.Revision)

	// Unknown fields and a malformed If-Match are 400.
	code, _, body = e.putPrices(`{"currency":"EUR","extra":1}`, `"`+v2.Revision+`"`)
	require.Equal(t, http.StatusBadRequest, code, body)
	code, _, body = e.putPrices(`{"currency":"EUR"}`, v2.Revision)
	require.Equal(t, http.StatusBadRequest, code, body)
}

func TestPriceListStaleIfMatch(t *testing.T) {
	e := start(t)
	// If-Match on a price list that does not exist.
	code, _, body := e.putPrices(spotPrices, `"12345"`)
	require.Equal(t, http.StatusPreconditionFailed, code, body)

	code, v, body := e.putPrices(spotPrices, "")
	require.Equal(t, http.StatusCreated, code, body)
	code, v2, body := e.putPrices(`{"currency":"USD"}`, `"`+v.Revision+`"`)
	require.Equal(t, http.StatusOK, code, body)
	// The first revision again: someone changed it since.
	code, _, body = e.putPrices(spotPrices, `"`+v.Revision+`"`)
	require.Equal(t, http.StatusPreconditionFailed, code, body)
	require.Contains(t, body, `"revision":"`+v2.Revision+`"`)
	// Creating when it exists is no create.
	var pl v1alpha1.PriceList
	require.NoError(t, e.c.Get(t.Context(), client.ObjectKey{Name: "default"}, &pl))
	require.Empty(t, pl.Spec.Machines)
}

// TestPriceListInvalidIs422: the API server's validation (the CRD's
// rules) answered 422 with its message.
func TestPriceListInvalidIs422(t *testing.T) {
	e := start(t)
	w := e.doWith("PUT", "/api/pricelist", `{"currency":"USD","machines":[{"name":"a","nodeSelector":{"k":"v"},"perHour":"abc"}]}`, nil)
	require.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "perHour")
	code, v, body := e.putPrices(spotPrices, "")
	require.Equal(t, http.StatusCreated, code, body)
	w = e.doWith("PUT", "/api/pricelist", `{"currency":"USD","machines":[{"name":"Bad Name","nodeSelector":{"k":"v"},"perHour":"1"}]}`,
		map[string]string{"If-Match": `"` + v.Revision + `"`})
	require.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
	require.Contains(t, errorOf(t, w), "name")
}
