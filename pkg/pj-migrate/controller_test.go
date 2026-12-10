package pjmigrate

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestRun checks configuration failures before starting the watch on either cluster.
func TestRun(t *testing.T) {
	valid := Cluster{Kubeconfig: "testdata/kubeconfig.yaml", Namespace: "ci"}
	missing := filepath.Join(t.TempDir(), "missing")
	for _, tc := range []struct {
		name     string
		src      Cluster
		dst      Cluster
		interval time.Duration
		filters  FilterOptions
		labelKey string
		wantErr  string
	}{
		{name: "missing source kubeconfig", labelKey: DefaultLabelKey, interval: time.Minute, wantErr: "--src-kubeconfig is required"},
		{name: "unreadable source kubeconfig", src: Cluster{Kubeconfig: missing, Namespace: "ci"}, labelKey: DefaultLabelKey, interval: time.Minute, wantErr: "load --src-kubeconfig"},
		{name: "missing source namespace", src: Cluster{Kubeconfig: valid.Kubeconfig}, labelKey: DefaultLabelKey, interval: time.Minute, wantErr: "--src-namespace is required"},
		{name: "missing destination kubeconfig", src: valid, labelKey: DefaultLabelKey, interval: time.Minute, wantErr: "--dst-kubeconfig is required"},
		{name: "invalid destination namespace", src: valid, dst: Cluster{Kubeconfig: valid.Kubeconfig, Namespace: "bad/name"}, labelKey: DefaultLabelKey, interval: time.Minute, wantErr: "invalid --dst-namespace"},
		{name: "zero delete interval", src: valid, dst: valid, wantErr: "--delete-interval must be positive"},
		{name: "negative delete interval", src: valid, dst: valid, interval: -time.Second, wantErr: "--delete-interval must be positive"},
		{name: "invalid job regex", labelKey: DefaultLabelKey, interval: time.Minute, filters: FilterOptions{JobPattern: "["}, wantErr: `invalid --job-filter "["`},
		{name: "empty marker key", interval: time.Minute, wantErr: `invalid --label ""`},
		{name: "invalid marker key", labelKey: "bad/key/name", interval: time.Minute, wantErr: `invalid --label "bad/key/name"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Run(t.Context(), tc.src, tc.dst, tc.filters, tc.labelKey, true, tc.interval)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Run() error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
