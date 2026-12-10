package main

import (
	"flag"
	"os"
	"time"

	"github.com/bombsimon/logrusr/v3"
	"github.com/sirupsen/logrus"

	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/openshift/ci-tools/pkg/pj-migrate"
)

// main runs the ProwJob mirror until interrupted.
func main() {
	logrus.SetFormatter(&logrus.TextFormatter{DisableColors: true})
	var src, dst pjmigrate.Cluster
	var filters pjmigrate.FilterOptions
	fs := flag.NewFlagSet("pj-migrate", flag.ExitOnError)
	fs.StringVar(&src.Kubeconfig, "src-kubeconfig", "", "Path to the source kubeconfig (required)")
	fs.StringVar(&src.Namespace, "src-namespace", "", "Namespace to watch on the source cluster (required)")
	fs.StringVar(&dst.Kubeconfig, "dst-kubeconfig", "", "Path to the destination kubeconfig (required)")
	fs.StringVar(&dst.Namespace, "dst-namespace", "", "Namespace to mirror into on the destination cluster (required)")
	fs.StringVar(&filters.States, "state-filter", pjmigrate.DefaultStateFilter, "Comma-separated source ProwJob states to mirror; empty matches none, * matches all")
	fs.StringVar(&filters.JobPattern, "job-filter", ".*", "Regular expression matching spec.job; empty matches none")
	fs.StringVar(&filters.Types, "pj-type-filter", "*", "Comma-separated source ProwJob types to mirror; empty matches none, * matches all")
	labelKey := fs.String("label", pjmigrate.DefaultLabelKey, "Label key to add with an empty value on mirrored ProwJobs")
	deleteInterval := fs.Duration("delete-interval", 3*time.Minute, "Interval between checks for destination ProwJobs missing from the source")
	dryRun := fs.Bool("dry-run", true, "Log planned changes without writing ProwJobs")
	if err := fs.Parse(os.Args[1:]); err != nil {
		logrus.Fatal(err)
	}
	if fs.NArg() != 0 {
		logrus.Fatalf("Unexpected positional argument %q", fs.Arg(0))
	}

	ctrl.SetLogger(logrusr.New(logrus.StandardLogger()))
	if err := pjmigrate.Run(ctrl.SetupSignalHandler(), src, dst, filters, *labelKey, *dryRun, *deleteInterval); err != nil {
		logrus.WithError(err).Fatal("ProwJob mirror failed")
	}
}
