package pjmigrate

import (
	"context"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	prowv1 "sigs.k8s.io/prow/pkg/apis/prowjobs/v1"
)

// cleanup removes destination ProwJobs whose names are absent from the source namespace.
type cleanup struct {
	sourceCache  client.Reader
	sourceAPI    client.Reader
	destination  client.Client // cache-backed reads, direct writes
	srcNamespace string
	dstNamespace string
	interval     time.Duration
	dryRun       bool
}

// Start runs a sweep at each interval until ctx is canceled. Failed operations are retried on the next sweep.
func (c *cleanup) Start(ctx context.Context) error {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := c.sweep(ctx); err != nil && ctx.Err() == nil {
				logrus.WithError(err).Error("ProwJob cleanup failed")
			}
		}
	}
}

// sweep compares both namespace caches and checks destination-only names for deletion.
func (c *cleanup) sweep(ctx context.Context) error {
	var src, dst prowv1.ProwJobList
	if err := c.sourceCache.List(ctx, &src, client.InNamespace(c.srcNamespace)); err != nil {
		return fmt.Errorf("list source ProwJobs in %s: %w", c.srcNamespace, err)
	}
	if err := c.destination.List(ctx, &dst, client.InNamespace(c.dstNamespace)); err != nil {
		return fmt.Errorf("list destination ProwJobs in %s: %w", c.dstNamespace, err)
	}
	names := sets.New[string]()
	for i := range src.Items {
		names.Insert(src.Items[i].Name)
	}
	var errs []error
	for i := range dst.Items {
		if err := ctx.Err(); err != nil {
			return err
		}
		job := &dst.Items[i]
		if names.Has(job.Name) {
			continue
		}
		if err := c.deleteIfAbsent(ctx, job); err != nil {
			errs = append(errs, err)
		}
	}
	return utilerrors.NewAggregate(errs)
}

// deleteIfAbsent deletes the listed version of job only after the source API returns NotFound.
func (c *cleanup) deleteIfAbsent(ctx context.Context, job *prowv1.ProwJob) error {
	srcKey := client.ObjectKey{Namespace: c.srcNamespace, Name: job.Name}
	err := c.sourceAPI.Get(ctx, srcKey, &prowv1.ProwJob{})
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get source ProwJob %s: %w", srcKey, err)
	}
	dstKey := client.ObjectKeyFromObject(job)
	if c.dryRun {
		logrus.Infof("Dry run: would delete destination ProwJob %s", dstKey)
		return nil
	}
	err = c.destination.Delete(ctx, job, client.Preconditions{UID: &job.UID, ResourceVersion: &job.ResourceVersion})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete destination ProwJob %s: %w", dstKey, err)
	}
	logrus.Infof("Deleted destination ProwJob %s", dstKey)
	return nil
}
