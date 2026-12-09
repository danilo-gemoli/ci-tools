// Package pjmigrate mirrors ProwJobs in selected states between Kubernetes clusters.
package pjmigrate

import (
	"context"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"

	"github.com/openshift/ci-tools/pkg/util"
)

// Cluster selects a kubeconfig's current context and a ProwJob namespace within it.
type Cluster struct {
	Kubeconfig string
	Namespace  string
}

// config checks the cluster flags and loads the selected kubeconfig.
func (c Cluster) config(prefix string) (*rest.Config, error) {
	if c.Kubeconfig == "" {
		return nil, fmt.Errorf("--%s-kubeconfig is required", prefix)
	}
	if c.Namespace == "" {
		return nil, fmt.Errorf("--%s-namespace is required", prefix)
	}
	if errs := validation.IsDNS1123Label(c.Namespace); len(errs) > 0 {
		return nil, fmt.Errorf("invalid --%s-namespace %q: %s", prefix, c.Namespace, strings.Join(errs, "; "))
	}
	cfg, err := util.LoadKubeConfig(c.Kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("load --%s-kubeconfig: %w", prefix, err)
	}
	return cfg, nil
}

// Run watches src and reconciles jobs matching the comma-separated stateFilter into dst until ctx is canceled.
// In dry-run mode it reads both clusters and logs the changes it would make.
func Run(ctx context.Context, src, dst Cluster, stateFilter string, dryRun bool) error {
	states, err := parseStateFilter(stateFilter)
	if err != nil {
		return err
	}
	srcConfig, err := src.config("src")
	if err != nil {
		return err
	}
	dstConfig, err := dst.config("dst")
	if err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := prowv1.AddToScheme(scheme); err != nil {
		return fmt.Errorf("register ProwJob types: %w", err)
	}
	mgr, err := ctrl.NewManager(srcConfig, ctrl.Options{
		Scheme:  scheme,
		Cache:   cache.Options{DefaultNamespaces: map[string]cache.Config{src.Namespace: {}}},
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		return fmt.Errorf("create source manager: %w", err)
	}
	destination, err := client.New(dstConfig, client.Options{Scheme: scheme})
	if err != nil {
		return fmt.Errorf("create destination client: %w", err)
	}
	m := &mirror{destination: destination, namespace: dst.Namespace, states: states, dryRun: dryRun}
	if err := ctrl.NewControllerManagedBy(mgr).
		For(&prowv1.ProwJob{}, builder.WithPredicates(predicate.NewPredicateFuncs(m.matchesState))).
		Complete(reconcile.AsReconciler(mgr.GetClient(), m)); err != nil {
		return fmt.Errorf("register ProwJob mirror: %w", err)
	}
	logrus.Infof("Mirroring ProwJobs from namespace %s to namespace %s (state-filter=%s, dry-run=%t)", src.Namespace, dst.Namespace, stateFilter, dryRun)
	return mgr.Start(ctx)
}
