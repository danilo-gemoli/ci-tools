package pjmigrate

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"
)

// failedLists counts rejected informer reads.
type failedLists int

// denyList records a list attempt and returns an error.
func (n *failedLists) denyList(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
	(*n)++
	return errors.New("list denied")
}

// TestCleanupStart checks the sweep interval and cancellation even when the cache is unavailable.
func TestCleanupStart(t *testing.T) {
	for _, tc := range []struct {
		name     string
		interval time.Duration
		want     failedLists
	}{
		{name: "retry each minute", interval: time.Minute, want: 2},
		{name: "cancel before first sweep", interval: 3 * time.Minute, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
				defer cancel()
				var calls failedLists
				c := cleanup{interval: tc.interval, sourceCache: fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{List: calls.denyList}).Build()}
				if err := c.Start(ctx); err != nil {
					t.Fatal(err)
				}
				if calls != tc.want {
					t.Errorf("got %d sweeps, want %d", calls, tc.want)
				}
			})
		})
	}
}

// pendingJob returns a ProwJob outside the default state filter.
func pendingJob(namespace, name string) *prowv1.ProwJob {
	return &prowv1.ProwJob{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Status:     prowv1.ProwJobStatus{State: prowv1.PendingState},
	}
}

// TestSweep compares namespace-scoped caches against an independent source API.
func TestSweep(t *testing.T) {
	var failures failedLists
	unavailable := interceptor.Funcs{List: failures.denyList}
	all := []string{"archive/cached", "archive/live", "archive/orphan", "other/orphan"}
	for _, tc := range []struct {
		name      string
		srcAccess interceptor.Funcs
		dstAccess interceptor.Funcs
		want      []string
		wantErr   string
	}{
		{name: "delete only confirmed orphans in the destination namespace", want: []string{"archive/cached", "archive/live", "other/orphan"}},
		{name: "source list failure", srcAccess: unavailable, want: all, wantErr: "list source ProwJobs in source: list denied"},
		{name: "destination list failure", dstAccess: unavailable, want: all, wantErr: "list destination ProwJobs in archive: list denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := fake.NewClientBuilder().WithObjects(pendingJob("archive", "cached"), pendingJob("archive", "live"), pendingJob("archive", "orphan"), pendingJob("other", "orphan")).Build()
			c := cleanup{
				sourceCache: fake.NewClientBuilder().WithObjects(pendingJob("source", "cached"), pendingJob("other", "orphan")).WithInterceptorFuncs(tc.srcAccess).Build(),
				sourceAPI:   fake.NewClientBuilder().WithObjects(pendingJob("source", "live")).Build(),
				destination: interceptor.NewClient(dst, tc.dstAccess), srcNamespace: "source", dstNamespace: "archive",
			}
			err := c.sweep(t.Context())
			if (err == nil) != (tc.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("sweep() error = %v, want %q", err, tc.wantErr)
			}
			var remaining prowv1.ProwJobList
			if err := dst.List(t.Context(), &remaining); err != nil {
				t.Fatal(err)
			}
			var got []string
			for i := range remaining.Items {
				got = append(got, client.ObjectKeyFromObject(&remaining.Items[i]).String())
			}
			slices.Sort(got)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected remaining ProwJobs (-want +got):\n%s", diff)
			}
		})
	}
}

// TestDeleteIfAbsent checks dry-run, inconclusive source reads and concurrent destination changes.
func TestDeleteIfAbsent(t *testing.T) {
	listed := pendingJob("archive", "job")
	listed.ResourceVersion = "42"
	updated := listed.DeepCopy()
	updated.ResourceVersion = "43"
	for _, tc := range []struct {
		name        string
		existing    *prowv1.ProwJob
		srcAccess   interceptor.Funcs
		dryRun      bool
		wantPresent bool
		wantErr     string
	}{
		{name: "dry run", existing: listed, dryRun: true, wantPresent: true},
		{name: "source check failed", existing: listed, srcAccess: interceptor.Funcs{Get: denyGet}, wantPresent: true, wantErr: "get source ProwJob source/job: get denied"},
		{name: "destination already deleted"},
		{name: "destination changed since list", existing: updated, wantPresent: true, wantErr: "delete destination ProwJob archive/job"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := fake.NewClientBuilder()
			if tc.existing != nil {
				dst.WithObjects(tc.existing.DeepCopy())
			}
			c := cleanup{srcNamespace: "source", sourceAPI: fake.NewClientBuilder().WithInterceptorFuncs(tc.srcAccess).Build(), destination: dst.Build(), dryRun: tc.dryRun}
			err := c.deleteIfAbsent(t.Context(), listed)
			if (err == nil) != (tc.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Errorf("deleteIfAbsent() error = %v, want %q", err, tc.wantErr)
			}
			err = c.destination.Get(t.Context(), client.ObjectKeyFromObject(listed), &prowv1.ProwJob{})
			if tc.wantPresent && err != nil || !tc.wantPresent && !apierrors.IsNotFound(err) {
				t.Errorf("get destination ProwJob: %v, want present = %t", err, tc.wantPresent)
			}
		})
	}
}
