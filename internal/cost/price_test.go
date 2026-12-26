package cost

import (
	"testing"

	"github.com/stretchr/testify/require"

	v1 "runnel.stream/runnel/api/v1alpha1"
)

// TestParseMicros: a decimal string becomes exact millionths; more than six
// decimals, a sign, text and the empty string are refused.
func TestParseMicros(t *testing.T) {
	for s, want := range map[string]int64{
		"0.031":         31000,
		"12":            12000000,
		"0":             0,
		"0.000001":      1,
		"1.5":           1500000,
		"999999.999999": 999999999999,
		// The largest value an int64 of micros holds.
		"9223372036854.775807": 9223372036854775807,
	} {
		got, err := ParseMicros(s)
		require.NoError(t, err, s)
		require.Equal(t, want, got, s)
	}
	for _, s := range []string{"0.0000001", "-1", "abc", "", ".5", "1.", "1.2.3", "+1", " 1", "9223372036854.775808", "99999999999999999999"} {
		_, err := ParseMicros(s)
		require.Error(t, err, s)
	}
}

// TestFirstMatchWins: when two entries match a machine, the first in the
// list prices it.
func TestFirstMatchWins(t *testing.T) {
	p := NewPrices(&v1.PriceListSpec{Machines: []v1.MachinePrice{
		{Name: "spot-cpu", NodeSelector: map[string]string{"pool": "spot", "zone": "a"}, PerHour: "0.031"},
		{Name: "any-spot", NodeSelector: map[string]string{"pool": "spot"}, PerHour: "0.050", Shared: true},
	}})
	group, micros, shared, ok := p.For(map[string]string{"pool": "spot", "zone": "a", "other": "x"})
	require.True(t, ok)
	require.Equal(t, "spot-cpu", group)
	require.Equal(t, int64(31000), micros)
	require.False(t, shared)

	// Without the zone only the second matches.
	group, micros, shared, ok = p.For(map[string]string{"pool": "spot"})
	require.True(t, ok)
	require.Equal(t, "any-spot", group)
	require.Equal(t, int64(50000), micros)
	require.True(t, shared)
}

// TestNoMatchIsUnpriced: a machine no entry fully matches is unpriced.
func TestNoMatchIsUnpriced(t *testing.T) {
	p := NewPrices(&v1.PriceListSpec{Machines: []v1.MachinePrice{
		{Name: "spot-cpu", NodeSelector: map[string]string{"pool": "spot", "zone": "a"}, PerHour: "0.031"},
	}})
	_, _, _, ok := p.For(map[string]string{"pool": "spot"})
	require.False(t, ok)
	_, _, _, ok = p.For(nil)
	require.False(t, ok)
}

// TestBadPriceSkipped: an entry whose perHour does not parse is passed
// over, and the next matching entry prices the machine.
func TestBadPriceSkipped(t *testing.T) {
	p := NewPrices(&v1.PriceListSpec{Machines: []v1.MachinePrice{
		{Name: "broken", NodeSelector: map[string]string{"pool": "spot"}, PerHour: "abc"},
		{Name: "spot", NodeSelector: map[string]string{"pool": "spot"}, PerHour: "0.040"},
	}})
	group, micros, _, ok := p.For(map[string]string{"pool": "spot"})
	require.True(t, ok)
	require.Equal(t, "spot", group)
	require.Equal(t, int64(40000), micros)

	only := NewPrices(&v1.PriceListSpec{Machines: []v1.MachinePrice{
		{Name: "broken", NodeSelector: map[string]string{"pool": "spot"}, PerHour: "-1"},
	}})
	_, _, _, ok = only.For(map[string]string{"pool": "spot"})
	require.False(t, ok)
}

// TestNilSpec: without a PriceList every machine is unpriced.
func TestNilSpec(t *testing.T) {
	_, _, _, ok := NewPrices(nil).For(map[string]string{"pool": "spot"})
	require.False(t, ok)
	_, _, _, ok = Prices{}.For(map[string]string{"pool": "spot"})
	require.False(t, ok)
}

// TestEmptySelectorSkipped: an entry with no nodeSelector would match every
// machine; the CRD refuses it, and a list that slipped through still
// prices nothing by it.
func TestEmptySelectorSkipped(t *testing.T) {
	p := NewPrices(&v1.PriceListSpec{Machines: []v1.MachinePrice{
		{Name: "all", PerHour: "1"},
		{Name: "empty", NodeSelector: map[string]string{}, PerHour: "2"},
		{Name: "spot", NodeSelector: map[string]string{"pool": "spot"}, PerHour: "0.040"},
	}})
	_, _, _, ok := p.For(map[string]string{"pool": "other"})
	require.False(t, ok)
	group, _, _, ok := p.For(map[string]string{"pool": "spot"})
	require.True(t, ok)
	require.Equal(t, "spot", group)
}

// TestSelectorCopied: Prices keeps its own copy of each selector, so a
// later change to the PriceList it was read from does not reach it.
func TestSelectorCopied(t *testing.T) {
	spec := &v1.PriceListSpec{Machines: []v1.MachinePrice{
		{Name: "spot", NodeSelector: map[string]string{"pool": "spot"}, PerHour: "0.040"},
	}}
	p := NewPrices(spec)
	spec.Machines[0].NodeSelector["pool"] = "other"
	_, _, _, ok := p.For(map[string]string{"pool": "spot"})
	require.True(t, ok)
}
