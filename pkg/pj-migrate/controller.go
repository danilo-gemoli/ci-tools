// Package pjmigrate mirrors selected ProwJobs between Kubernetes clusters.
package pjmigrate

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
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
	if errs := content.IsDNS1123Label(c.Namespace); len(errs) > 0 {
		return nil, fmt.Errorf("invalid --%s-namespace %q: %s", prefix, c.Namespace, strings.Join(errs, "; "))
	}
	cfg, err := util.LoadKubeConfig(c.Kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("load --%s-kubeconfig: %w", prefix, err)
	}
	return cfg, nil
}

// Run marks mirrored jobs with labelKey and periodically deletes jobs in dst that no longer exist in src.
// In dry-run mode it reads both clusters and logs the changes it would make.
func Run(ctx context.Context, src, dst Cluster, filters FilterOptions, labelKey string, dryRun bool, deleteInterval time.Duration) error {
	if deleteInterval <= 0 {
		return fmt.Errorf("--delete-interval must be positive, got %s", deleteInterval)
	}
	if errs := content.IsLabelKey(labelKey); len(errs) > 0 {
		return fmt.Errorf("invalid --label %q: %s", labelKey, strings.Join(errs, "; "))
	}
	filter, err := filters.compile()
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
	destination, err := cluster.New(dstConfig, func(opts *cluster.Options) {
		opts.Scheme = scheme
		opts.Cache.DefaultNamespaces = map[string]cache.Config{dst.Namespace: {}}
	})
	if err != nil {
		return fmt.Errorf("create destination cluster: %w", err)
	}
	if err := mgr.Add(destination); err != nil {
		return fmt.Errorf("register destination cluster: %w", err)
	}
	dstClient := destination.GetClient()
	m := &mirror{destination: dstClient, namespace: dst.Namespace, filter: filter, labelKey: labelKey, dryRun: dryRun}
	if err := ctrl.NewControllerManagedBy(mgr).
		For(&prowv1.ProwJob{}, builder.WithPredicates(predicate.NewPredicateFuncs(filter.matches))).
		Complete(reconcile.AsReconciler(mgr.GetClient(), m)); err != nil {
		return fmt.Errorf("register ProwJob mirror: %w", err)
	}
	if err := mgr.Add(&cleanup{
		sourceCache: mgr.GetCache(), sourceAPI: mgr.GetAPIReader(), destination: dstClient,
		srcNamespace: src.Namespace, dstNamespace: dst.Namespace, interval: deleteInterval, dryRun: dryRun,
	}); err != nil {
		return fmt.Errorf("register ProwJob cleanup: %w", err)
	}
	logrus.Infof("Mirroring ProwJobs from namespace %s to namespace %s (state-filter=%q, job-filter=%q, pj-type-filter=%q, delete-interval=%s, dry-run=%t)",
		src.Namespace, dst.Namespace, filters.States, filters.JobPattern, filters.Types, deleteInterval, dryRun)
	return mgr.Start(ctx)
}
