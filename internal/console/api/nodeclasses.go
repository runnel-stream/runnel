package api

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"runnel.stream/runnel/api/v1alpha1"
)

// maxNodeClasses is how many NodeClasses GET /api/nodeclasses lists, by
// name.
const maxNodeClasses = 50

// nodeClassSummary is what a picker of a class sees: its name, description
// and default resources, and how many machines it has now (left out when
// the Nodes cannot be read). Its nodeSelector and tolerations (where its
// pods land) stay with the admin who wrote it.
type nodeClassSummary struct {
	Name        string                      `json:"name"`
	Description string                      `json:"description"`
	Resources   corev1.ResourceRequirements `json:"resources"`
	*nodeCounts
}

// nodeClassesView is the body of GET /api/nodeclasses. OtherNodes is how
// many Nodes no class matches: a number beside the list and not an entry of
// it, since every entry is a class that may be picked. NodesAsOf is when
// the Nodes were read; both are left out when they could not be, and
// NodesMessage says why, or what else is unknown. Coordinators is there
// only with worker coordinators.
type nodeClassesView struct {
	NodeClasses  []nodeClassSummary `json:"nodeClasses"`
	OtherNodes   *int               `json:"otherNodes,omitempty"`
	NodesAsOf    *time.Time         `json:"nodesAsOf,omitempty"`
	NodesMessage string             `json:"nodesMessage,omitempty"`
	Coordinators *coordinatorCounts `json:"coordinators,omitempty"`
}

// listNodeClasses answers GET /api/nodeclasses: the installation's
// NodeClasses, by name, at most maxNodeClasses, with the machines of each.
// Nodes that cannot be read (a ClusterRole older than this console) leave
// the counts out, never the classes.
func (a *api) listNodeClasses(w http.ResponseWriter, r *http.Request) {
	var list v1alpha1.NodeClassList
	if err := a.Reader.List(r.Context(), &list); err != nil {
		writeAPIError(w, err)
		return
	}
	slices.SortFunc(list.Items, func(x, y v1alpha1.NodeClass) int { return strings.Compare(x.Name, y.Name) })
	out := nodeClassesView{NodeClasses: make([]nodeClassSummary, 0, min(len(list.Items), maxNodeClasses))}
	var counts map[string]*nodeCounts
	switch rep, err := a.nodeReport(r.Context(), list.Items); {
	case err == nil:
		counts = rep.byClass
		out.OtherNodes, out.NodesAsOf, out.NodesMessage = &rep.other, &rep.asOf, rep.message
		out.Coordinators = rep.coordinators
	case apierrors.IsForbidden(err):
		out.NodesMessage = "the console may not list nodes: its ClusterRole predates this version; install this version again (or apply deploy/base)"
	default:
		out.NodesMessage = fmt.Sprintf("the nodes cannot be read: %v", err)
	}
	for _, nc := range list.Items[:min(len(list.Items), maxNodeClasses)] {
		out.NodeClasses = append(out.NodeClasses, nodeClassSummary{Name: nc.Name, Description: nc.Spec.Description,
			Resources: nc.Spec.Resources, nodeCounts: counts[nc.Name]})
	}
	writeJSON(w, http.StatusOK, out)
}
