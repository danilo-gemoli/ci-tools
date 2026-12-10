package pjmigrate

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"k8s.io/apimachinery/pkg/util/sets"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"
)

// TestParseStateFilter checks the parsed states and rejects malformed lists.
func TestParseStateFilter(t *testing.T) {
	for _, tc := range []struct {
		name    string
		value   string
		want    sets.Set[prowv1.ProwJobState]
		wantErr string
	}{
		{name: "terminal default", value: DefaultStateFilter, want: sets.New(prowv1.SuccessState, prowv1.FailureState, prowv1.ErrorState, prowv1.AbortedState)},
		{name: "single state", value: "pending", want: sets.New(prowv1.PendingState)},
		{name: "mixed states with spaces and duplicates", value: "scheduling, triggered , failure,triggered", want: sets.New(prowv1.SchedulingState, prowv1.TriggeredState, prowv1.FailureState)},
		{name: "empty filter", value: "", want: sets.New[prowv1.ProwJobState]()},
		{name: "whitespace filter", value: "  ", want: sets.New[prowv1.ProwJobState]()},
		{name: "wildcard", value: "*", want: sets.New[prowv1.ProwJobState](wildcard)},
		{name: "wildcard in list", value: "pending, *", want: sets.New(prowv1.PendingState, wildcard)},
		{name: "empty entry", value: "pending, ", wantErr: `invalid --state-filter entry ""`},
		{name: "unknown state", value: "pending,failed", wantErr: `invalid --state-filter entry "failed"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			states, err := parseStateFilter(tc.value)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("parseStateFilter() error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tc.want, states); diff != "" {
				t.Errorf("unexpected states (-want +got):\n%s", diff)
			}
		})
	}
}
