package v1alpha1_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/test/envtest"
)

// TestPriceListValidation: the PriceList is cluster-scoped and named
// default; its currency defaults to USD; perHour is a plain decimal of zero
// or more; machine names are unique.
func TestPriceListValidation(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	list := func(name string, machines ...v1.MachinePrice) *v1.PriceList {
		return &v1.PriceList{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: v1.PriceListSpec{Machines: machines}}
	}
	spot := map[string]string{"runnel.stream/pool": "spot-cpu"}

	// Any name but default is refused.
	err := c.Create(ctx, list("prices", v1.MachinePrice{Name: "spot-cpu", NodeSelector: spot, PerHour: "0.031"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "named default")

	// perHour is a decimal of zero or more.
	for _, bad := range []string{"abc", "-1", "0.0000001", "1e3", ""} {
		err := c.Create(ctx, list(names.PriceListName, v1.MachinePrice{Name: "spot-cpu", NodeSelector: spot, PerHour: bad}))
		require.Error(t, err, bad)
		require.Contains(t, err.Error(), "spec.machines[0].perHour", bad)
	}
	// Machine names are unique.
	err = c.Create(ctx, list(names.PriceListName,
		v1.MachinePrice{Name: "spot-cpu", NodeSelector: spot, PerHour: "0.031"},
		v1.MachinePrice{Name: "spot-cpu", NodeSelector: map[string]string{"pool": "other"}, PerHour: "0.040"},
	))
	require.Error(t, err)
	require.Contains(t, err.Error(), "Duplicate value")
	// A machine name is a DNS label, and its selector is not empty.
	err = c.Create(ctx, list(names.PriceListName, v1.MachinePrice{Name: "Spot_CPU", NodeSelector: spot, PerHour: "1"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "spec.machines[0].name")
	err = c.Create(ctx, list(names.PriceListName, v1.MachinePrice{Name: "all", PerHour: "1"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "spec.machines[0].nodeSelector: Required value")
	err = c.Create(ctx, list(names.PriceListName, v1.MachinePrice{Name: "all", NodeSelector: map[string]string{}, PerHour: "1"}))
	require.Error(t, err)
	require.Contains(t, err.Error(), "spec.machines[0].nodeSelector")

	// A valid list is accepted, cluster-scoped, with the default currency.
	ok := list(names.PriceListName,
		v1.MachinePrice{Name: "spot-cpu", NodeSelector: spot, PerHour: "0.031"},
		v1.MachinePrice{Name: "general", NodeSelector: map[string]string{"cloud.google.com/gke-nodepool": "pool-2"}, PerHour: "0.017", Shared: true},
		v1.MachinePrice{Name: "free", NodeSelector: map[string]string{"pool": "free"}, PerHour: "0"},
	)
	require.NoError(t, c.Create(ctx, ok))
	var got v1.PriceList
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(ok), &got))
	require.Empty(t, got.Namespace)
	require.Equal(t, "USD", got.Spec.Currency)
	require.Len(t, got.Spec.Machines, 3)
	require.Equal(t, "spot-cpu", got.Spec.Machines[0].Name)
	require.True(t, got.Spec.Machines[1].Shared)
	require.False(t, got.Spec.Machines[0].Shared)

	// The currency is at most eight characters.
	got.Spec.Currency = "DOLLARSXX"
	err = c.Update(ctx, &got)
	require.Error(t, err)
	require.Contains(t, err.Error(), "spec.currency")
}
