package pjmigrate

import (
	"context"
	"fmt"

	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"
)

// mirror reconciles source jobs against their same-named destination copies.
type mirror struct {
	destination client.Client
	namespace   string
	states      sets.Set[prowv1.ProwJobState]
	dryRun      bool
}

// matchesState reports whether obj is a ProwJob selected by the state filter.
func (m *mirror) matchesState(obj client.Object) bool {
	pj, ok := obj.(*prowv1.ProwJob)
	return ok && pj != nil && m.states.HasAny(anyState, pj.Status.State)
}

// Reconcile creates or updates the destination copy if src still matches the state filter.
func (m *mirror) Reconcile(ctx context.Context, src *prowv1.ProwJob) (reconcile.Result, error) {
	if !m.matchesState(src) {
		return reconcile.Result{}, nil
	}
	key := client.ObjectKey{Namespace: m.namespace, Name: src.Name}
	var current prowv1.ProwJob
	err := m.destination.Get(ctx, key, &current)
	create := apierrors.IsNotFound(err)
	if err != nil && !create {
		return reconcile.Result{}, fmt.Errorf("get destination ProwJob %s: %w", key, err)
	}

	// Start from destination metadata so identity, ownership and lifecycle stay cluster-local.
	desired := current
	desired.Name, desired.Namespace = key.Name, key.Namespace
	desired.Labels, desired.Annotations = src.Labels, src.Annotations
	desired.Spec, desired.Status = src.Spec, src.Status
	verb := "update"
	if create {
		verb = "create"
	} else if equality.Semantic.DeepEqual(&current, &desired) {
		return reconcile.Result{}, nil
	}
	if m.dryRun {
		logrus.Infof("Dry run: would %s destination ProwJob %s", verb, key)
		return reconcile.Result{}, nil
	}
	if create {
		err = m.destination.Create(ctx, &desired)
	} else {
		err = m.destination.Update(ctx, &desired)
	}
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("%s destination ProwJob %s: %w", verb, key, err)
	}
	logrus.Infof("Mirrored ProwJob %s to %s (%s)", client.ObjectKeyFromObject(src), key, verb)
	return reconcile.Result{}, nil
}
