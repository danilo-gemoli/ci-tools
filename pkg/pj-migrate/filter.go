package pjmigrate

import (
	"fmt"
	"regexp"
	"strings"

	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"
)

// FilterOptions selects source ProwJobs by state, job name, and type. An empty criterion matches nothing.
type FilterOptions struct {
	States     string // comma-separated status.state values
	JobPattern string // regular expression for spec.job
	Types      string // comma-separated spec.type values
}

// wildcard matches any state or type, including an unset value.
const wildcard = "*"

// sourceFilter holds the parsed criteria used by the event predicate and the reconciler.
type sourceFilter struct {
	states sets.Set[prowv1.ProwJobState]
	job    *regexp.Regexp
	types  sets.Set[prowv1.ProwJobType]
}

// compile parses the filter flags once, rejecting invalid states and regular expressions.
func (o FilterOptions) compile() (sourceFilter, error) {
	states, err := parseStateFilter(o.States)
	if err != nil {
		return sourceFilter{}, err
	}
	f := sourceFilter{states: states, types: sets.New[prowv1.ProwJobType]()}
	if o.JobPattern != "" {
		f.job, err = regexp.Compile(o.JobPattern)
		if err != nil {
			return sourceFilter{}, fmt.Errorf("invalid --job-filter %q: %w", o.JobPattern, err)
		}
	}
	for entry := range strings.SplitSeq(o.Types, ",") {
		if typ := strings.TrimSpace(entry); typ != "" {
			f.types.Insert(prowv1.ProwJobType(typ))
		}
	}
	return f, nil
}

// matches reports whether obj is a ProwJob satisfying all three source filters.
func (f sourceFilter) matches(obj client.Object) bool {
	pj, ok := obj.(*prowv1.ProwJob)
	return ok && pj != nil && f.states.HasAny(wildcard, pj.Status.State) &&
		f.types.HasAny(wildcard, pj.Spec.Type) && f.job != nil && f.job.MatchString(pj.Spec.Job)
}
