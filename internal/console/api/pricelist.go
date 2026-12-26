package api

// The price list: the one cluster-scoped PriceList, default, that says
// what the cluster's machines cost (the operator's meter prices each
// minute by it). Read whole and written whole:
//
//	GET /api/pricelist   {currency, machines, revision}; revision "" when absent
//	PUT /api/pricelist   {currency, machines}, If-Match: "<revision>"
//
// The revision is the object's resourceVersion, also sent as the ETag. A
// write creates the PriceList when it is absent (no If-Match needed);
// once it exists, a write without If-Match is 428 and one whose revision
// is no longer the object's 412, both with the current revision. The API
// server checks the revision itself (the update carries it), so two
// writers never both win. The CRD's validation is answered 422 with the
// API server's message. Every write goes to the audit log.

import (
	"net/http"
	"regexp"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
)

// priceListName is the name of the one PriceList.
const priceListName = "default"

// priceListView is the body of GET and PUT /api/pricelist.
type priceListView struct {
	Currency string                  `json:"currency"`
	Machines []v1alpha1.MachinePrice `json:"machines"`
	Revision string                  `json:"revision"`
}

func priceListOf(pl *v1alpha1.PriceList) priceListView {
	v := priceListView{Currency: pl.Spec.Currency, Machines: pl.Spec.Machines, Revision: pl.ResourceVersion}
	if v.Machines == nil {
		v.Machines = []v1alpha1.MachinePrice{}
	}
	return v
}

func writePriceList(w http.ResponseWriter, code int, v priceListView) {
	if v.Revision != "" {
		w.Header().Set("ETag", `"`+v.Revision+`"`)
	}
	writeJSON(w, code, v)
}

// resourceVersionTag is a strong entity tag holding a resourceVersion.
var resourceVersionTag = regexp.MustCompile(`^"[0-9A-Za-z._-]{1,64}"$`)

// getPriceList answers GET /api/pricelist.
func (a *api) getPriceList(w http.ResponseWriter, r *http.Request) {
	var pl v1alpha1.PriceList
	switch err := a.Reader.Get(r.Context(), client.ObjectKey{Name: priceListName}, &pl); {
	case apierrors.IsNotFound(err):
		writePriceList(w, http.StatusOK, priceListView{Machines: []v1alpha1.MachinePrice{}})
	case err != nil:
		writeAPIError(w, err)
	default:
		writePriceList(w, http.StatusOK, priceListOf(&pl))
	}
}

// putPriceList answers PUT /api/pricelist.
func (a *api) putPriceList(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Currency string                  `json:"currency"`
		Machines []v1alpha1.MachinePrice `json:"machines"`
	}
	if !decode(w, r, maxBody, &body) {
		return
	}
	match := ""
	if im := r.Header.Values("If-Match"); len(im) > 0 {
		if len(im) != 1 || !resourceVersionTag.MatchString(im[0]) {
			writeError(w, http.StatusBadRequest, `If-Match must be one strong entity tag holding the price list's revision: "<revision>"`)
			return
		}
		match = strings.Trim(im[0], `"`)
	}
	spec := v1alpha1.PriceListSpec{Currency: body.Currency, Machines: body.Machines}
	ctx := r.Context()
	var pl v1alpha1.PriceList
	err := a.Reader.Get(ctx, client.ObjectKey{Name: priceListName}, &pl)
	code := http.StatusOK
	switch {
	case apierrors.IsNotFound(err) && match != "":
		writeJSON(w, http.StatusPreconditionFailed, map[string]string{"error": "the price list does not exist", "revision": ""})
		return
	case apierrors.IsNotFound(err):
		pl = v1alpha1.PriceList{ObjectMeta: metav1.ObjectMeta{Name: priceListName}, Spec: spec}
		err = a.Client.Create(ctx, &pl)
		code = http.StatusCreated
	case err != nil:
		writeAPIError(w, err)
		return
	case match == "":
		writeJSON(w, http.StatusPreconditionRequired, map[string]string{
			"error": "the price list exists: send If-Match with the revision it was read at", "revision": pl.ResourceVersion})
		return
	case match != pl.ResourceVersion:
		writeJSON(w, http.StatusPreconditionFailed, map[string]string{
			"error": "the price list was changed since it was read", "revision": pl.ResourceVersion})
		return
	default:
		pl.Spec = spec
		err = a.Client.Update(ctx, &pl)
	}
	switch {
	case err == nil:
	case apierrors.IsInvalid(err):
		writeError(w, http.StatusUnprocessableEntity, "%s", err.Error())
		return
	case apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err):
		// Changed (or made) by someone else between the read and the write.
		cur := ""
		var now v1alpha1.PriceList
		if a.Reader.Get(ctx, client.ObjectKey{Name: priceListName}, &now) == nil {
			cur = now.ResourceVersion
		}
		writeJSON(w, http.StatusPreconditionFailed, map[string]string{
			"error": "the price list was changed since it was read", "revision": cur})
		return
	default:
		writeAPIError(w, err)
		return
	}
	names := make([]string, 0, len(pl.Spec.Machines))
	for _, m := range pl.Spec.Machines {
		names = append(names, m.Name+"="+m.PerHour)
	}
	a.audit("pricelist put", "pricelist", priceListName, "currency", pl.Spec.Currency, "machines", names)
	writePriceList(w, code, priceListOf(&pl))
}
