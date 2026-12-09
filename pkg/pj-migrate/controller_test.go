package pjmigrate

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestRun checks configuration failures before starting the watch on either cluster.
func TestRun(t *testing.T) {
	valid := Cluster{Kubeconfig: "testdata/kubeconfig.yaml", Namespace: "ci"}
	missing := filepath.Join(t.TempDir(), "missing")
	for _, tc := range []struct {
		name    string
		src     Cluster
		dst     Cluster
		wantErr string
	}{
		{name: "missing source kubeconfig", wantErr: "--src-kubeconfig is required"},
		{name: "unreadable source kubeconfig", src: Cluster{Kubeconfig: missing, Namespace: "ci"}, wantErr: "load --src-kubeconfig"},
		{name: "missing source namespace", src: Cluster{Kubeconfig: valid.Kubeconfig}, wantErr: "--src-namespace is required"},
		{name: "missing destination kubeconfig", src: valid, wantErr: "--dst-kubeconfig is required"},
		{name: "invalid destination namespace", src: valid, dst: Cluster{Kubeconfig: valid.Kubeconfig, Namespace: "bad/name"}, wantErr: "invalid --dst-namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Run(t.Context(), tc.src, tc.dst, DefaultStateFilter, true)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Run() error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
