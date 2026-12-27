package kube

import (
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
)

// GiveUp is giveUp, for the tests.
func GiveUp(cfg *rest.Config, o ElectOptions) error {
	c, err := coordinationv1client.NewForConfig(cfg)
	if err != nil {
		return err
	}
	giveUp(c, o)
	return nil
}
