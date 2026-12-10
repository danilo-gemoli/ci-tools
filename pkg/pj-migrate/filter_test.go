package pjmigrate

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"
)

// TestSourceFilterMatches checks that state, job regex and literal type entries all match the source.
func TestSourceFilterMatches(t *testing.T) {
	pj := &prowv1.ProwJob{
		ObjectMeta: metav1.ObjectMeta{Name: "resource-name"},
		Spec:       prowv1.ProwJobSpec{Job: "pull-ci-example-unit", Type: "custom"},
		Status:     prowv1.ProwJobStatus{State: prowv1.SuccessState},
	}
	for _, tc := range []struct {
		name   string
		states string
		job    string
		types  string
		pj     *prowv1.ProwJob
		want   bool
	}{
		{name: "regex substring and custom type in list", states: "pending,success", job: `example-(unit|lint)$`, types: "presubmit, custom ", pj: pj, want: true},
		{name: "job pattern does not match resource name", states: "*", job: "^resource-name$", types: "*", pj: pj},
		{name: "type is an exact string", states: "*", job: ".*", types: "cus.*", pj: pj},
		{name: "empty state matches nothing", job: ".*", types: "*", pj: pj},
		{name: "empty regex matches nothing", states: "*", types: "*", pj: pj},
		{name: "empty type list matches nothing", states: "*", job: ".*", pj: pj},
		{name: "wildcards include unset fields", states: "success,*", job: ".*", types: "periodic, *", pj: &prowv1.ProwJob{}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := (FilterOptions{States: tc.states, JobPattern: tc.job, Types: tc.types}).compile()
			if err != nil {
				t.Fatal(err)
			}
			if got := f.matches(tc.pj); got != tc.want {
				t.Errorf("matches() = %t, want %t", got, tc.want)
			}
		})
	}
}
