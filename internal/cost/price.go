// Package cost prices the cluster's machines from the PriceList. Money is
// kept in micros (millionths of the currency's unit) as int64, so sums are
// exact.
package cost

import (
	"errors"
	"maps"
	"math"
	"strconv"
	"strings"

	v1 "runnel.stream/runnel/api/v1alpha1"
)

// microsPerUnit is the number of micros in one unit of the currency.
const microsPerUnit = 1_000_000

// errBadPrice is returned for a price that is not a plain decimal of zero
// or more with at most six decimals.
var errBadPrice = errors.New("a price is a decimal of zero or more with at most six decimals")

// ParseMicros turns a decimal string such as "0.031" into micros (31000),
// exactly. A sign, an exponent, more than six decimals, a missing digit on
// either side of the point and a value past int64 are refused.
func ParseMicros(s string) (int64, error) {
	whole, frac, dotted := strings.Cut(s, ".")
	if !digits(whole) || (dotted && !digits(frac)) || len(frac) > 6 {
		return 0, errBadPrice
	}
	var f int64
	if dotted {
		f, _ = strconv.ParseInt(frac+strings.Repeat("0", 6-len(frac)), 10, 64)
	}
	w, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || w > (math.MaxInt64-f)/microsPerUnit {
		return 0, errBadPrice
	}
	return w*microsPerUnit + f, nil
}

// digits says whether s is one or more ASCII digits.
func digits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// price is one usable entry of a PriceList.
type price struct {
	group    string
	selector map[string]string
	micros   int64
	shared   bool
}

// Prices are a PriceList's entries in order, those whose perHour does not
// parse or whose nodeSelector is empty left out. The zero value prices nothing.
type Prices struct {
	entries []price
}

// NewPrices reads a PriceList's spec; a nil spec gives no prices. An entry
// with an empty nodeSelector is left out, since it would price every
// machine (the CRD refuses it, but a list may predate that). Each selector
// is copied, so the Prices do not share a map with an informer's cache.
func NewPrices(spec *v1.PriceListSpec) Prices {
	if spec == nil {
		return Prices{}
	}
	var p Prices
	for _, m := range spec.Machines {
		micros, err := ParseMicros(m.PerHour)
		if err != nil || len(m.NodeSelector) == 0 {
			continue
		}
		p.entries = append(p.entries, price{group: m.Name, selector: maps.Clone(m.NodeSelector), micros: micros, shared: m.Shared})
	}
	return p
}

// For prices a machine by its labels: the first entry whose nodeSelector
// all match gives the group's name, its price per hour in micros and
// whether the machine is shared. ok is false when no entry matches: the
// machine is unpriced.
func (p Prices) For(labels map[string]string) (group string, microsPerHour int64, shared, ok bool) {
	for _, e := range p.entries {
		if matches(e.selector, labels) {
			return e.group, e.micros, e.shared, true
		}
	}
	return "", 0, false, false
}

// matches says whether labels hold every key of selector with its value.
func matches(selector, labels map[string]string) bool {
	for k, v := range selector {
		got, found := labels[k]
		if !found || got != v {
			return false
		}
	}
	return true
}
