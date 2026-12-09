package pjmigrate

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/util/sets"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"
)

// DefaultStateFilter selects terminal ProwJobs when --state-filter is omitted.
const DefaultStateFilter = "success,failure,error,aborted"

// anyState is the filter entry that matches every ProwJob, even if its state is unset.
const anyState prowv1.ProwJobState = "*"

// parseStateFilter parses a comma-separated state filter. An empty filter selects no jobs.
func parseStateFilter(value string) (sets.Set[prowv1.ProwJobState], error) {
	states := sets.New[prowv1.ProwJobState]()
	if strings.TrimSpace(value) == "" {
		return states, nil
	}
	// Prow's GetAllProwJobStates currently omits scheduling.
	valid := sets.New(prowv1.GetAllProwJobStates()...).Insert(prowv1.SchedulingState, anyState)
	for entry := range strings.SplitSeq(value, ",") {
		state := prowv1.ProwJobState(strings.TrimSpace(entry))
		if !valid.Has(state) {
			return nil, fmt.Errorf("invalid --state-filter entry %q (valid states: %v)", state, sets.List(valid))
		}
		states.Insert(state)
	}
	return states, nil
}
