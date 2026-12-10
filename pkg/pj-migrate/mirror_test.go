package pjmigrate

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"
)

// denyGet simulates a destination read failure other than NotFound.
func denyGet(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("get denied")
}

// denyCreate rejects writes on a read-only destination.
func denyCreate(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
	return errors.New("create denied")
}

// denyUpdate rejects writes on a read-only destination.
func denyUpdate(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
	return errors.New("update denied")
}

// TestReconcile exercises source events against an independent destination client.
func TestReconcile(t *testing.T) {
	filter, err := (FilterOptions{States: "pending,success", JobPattern: "^unit$", Types: "presubmit,periodic"}).compile()
	if err != nil {
		t.Fatal(err)
	}
	finished := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	src := &prowv1.ProwJob{
		ObjectMeta: metav1.ObjectMeta{
			Name: "job-123", Namespace: "source", Labels: map[string]string{"job": "unit"}, Annotations: map[string]string{"note": "new"},
			UID: "source-uid", ResourceVersion: "42", Generation: 3, CreationTimestamp: finished,
			Finalizers: []string{"source/finalizer"}, OwnerReferences: []metav1.OwnerReference{{Name: "source-owner"}},
		},
		Spec:   prowv1.ProwJobSpec{Job: "unit", Type: prowv1.PeriodicJob, Cluster: "build01", Namespace: "test-pods"},
		Status: prowv1.ProwJobStatus{State: prowv1.SuccessState, CompletionTime: &finished, BuildID: "123"},
	}
	active := src.DeepCopy()
	active.Status.State = prowv1.PendingState
	active.Status.CompletionTime = nil
	unselected := src.DeepCopy()
	unselected.Status.State = prowv1.FailureState
	otherJob := src.DeepCopy()
	otherJob.Spec.Job = "lint"
	otherType := src.DeepCopy()
	otherType.Spec.Type = prowv1.PostsubmitJob
	unlabeled := src.DeepCopy()
	unlabeled.Labels = nil
	conflicting := src.DeepCopy()
	conflicting.Labels[DefaultLabelKey] = "false"
	created := &prowv1.ProwJob{
		ObjectMeta: metav1.ObjectMeta{Name: src.Name, Namespace: "archive", Labels: map[string]string{"job": "unit", DefaultLabelKey: ""}, Annotations: src.Annotations},
		Spec:       src.Spec, Status: src.Status,
	}
	createdActive := created.DeepCopy()
	createdActive.Status = active.Status
	const customKey = "example.org/mirrored"
	custom := created.DeepCopy()
	custom.Labels = map[string]string{customKey: ""}
	updated := created.DeepCopy()
	updated.UID = "destination-uid"
	updated.Finalizers = []string{"destination/finalizer"}
	missingMarker := updated.DeepCopy()
	delete(missingMarker.Labels, DefaultLabelKey)
	nonemptyMarker := updated.DeepCopy()
	nonemptyMarker.Labels[DefaultLabelKey] = "true"
	stale := updated.DeepCopy()
	stale.Labels, stale.Annotations = nil, map[string]string{"stale": "true"}
	stale.Spec.Job = "old-name"
	stale.Status.State = prowv1.FailureState
	beforeReport := updated.DeepCopy()
	beforeReport.Status.BuildID = ""
	readOnly := interceptor.Funcs{Create: denyCreate, Update: denyUpdate}

	for _, tc := range []struct {
		name     string
		source   *prowv1.ProwJob
		existing *prowv1.ProwJob
		labelKey string
		dryRun   bool
		access   interceptor.Funcs
		want     *prowv1.ProwJob
		wantErr  string
	}{
		{name: "create", source: src, want: created},
		{name: "custom marker on unlabeled job", source: unlabeled, labelKey: customKey, want: custom},
		{name: "repair missing marker despite conflicting source label", source: conflicting, existing: missingMarker, want: updated},
		{name: "clear previous marker value", source: src, existing: nonemptyMarker, want: updated},
		{name: "update", source: src, existing: stale, want: updated},
		{name: "terminal status details changed", source: src, existing: beforeReport, want: updated},
		{name: "unchanged", source: src, existing: updated, access: readOnly, want: updated},
		{name: "selected active source", source: active, want: createdActive},
		{name: "unselected terminal source", source: unselected, existing: stale, access: readOnly, want: stale},
		{name: "job name mismatch skips create", source: otherJob, access: readOnly},
		{name: "job type mismatch skips update", source: otherType, existing: stale, access: readOnly, want: stale},
		{name: "deleted source", existing: stale, access: readOnly, want: stale},
		{name: "dry-run create", source: src, dryRun: true, access: readOnly},
		{name: "dry-run update", source: src, existing: stale, dryRun: true, access: readOnly, want: stale},
		{name: "get error", source: src, access: interceptor.Funcs{Get: denyGet}, wantErr: "get destination ProwJob archive/job-123: get denied"},
		{name: "create error", source: src, access: readOnly, wantErr: "create destination ProwJob archive/job-123: create denied"},
		{name: "update error", source: src, existing: stale, access: readOnly, wantErr: "update destination ProwJob archive/job-123: update denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, dest := fake.NewClientBuilder(), fake.NewClientBuilder()
			if tc.source != nil {
				source.WithObjects(tc.source.DeepCopy())
			}
			if tc.existing != nil {
				dest.WithObjects(tc.existing.DeepCopy())
			}
			dst := dest.WithInterceptorFuncs(tc.access).Build()
			labelKey := DefaultLabelKey
			if tc.labelKey != "" {
				labelKey = tc.labelKey
			}
			r := reconcile.AsReconciler(source.Build(), &mirror{destination: dst, namespace: "archive", filter: filter, labelKey: labelKey, dryRun: tc.dryRun})
			_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(src)})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("Reconcile() error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got := &prowv1.ProwJob{}
			err = dst.Get(t.Context(), client.ObjectKeyFromObject(created), got)
			if tc.want == nil {
				if !apierrors.IsNotFound(err) {
					t.Errorf("Get() error = %v, want NotFound", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tc.want, got, cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ResourceVersion")); diff != "" {
				t.Errorf("unexpected destination ProwJob (-want +got):\n%s", diff)
			}
		})
	}
}
