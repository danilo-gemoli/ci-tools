# pj-migrate

`pj-migrate` watches one source namespace and copies ProwJobs whose `status.state` matches `--state-filter` into a destination namespace. It picks up matching jobs at startup and creates or updates their copies as matching events arrive. If a job moves to an unselected state or is deleted, its destination copy is left as it was.

```sh
pj-migrate --src-kubeconfig /path/to/source.kubeconfig --src-namespace ci \
  --dst-kubeconfig /path/to/destination.kubeconfig --dst-namespace ci-archive \
  --state-filter=failure,error
```

The example mirrors only `failure` and `error` jobs. The flag accepts a comma-separated list of `scheduling`, `triggered`, `pending`, `success`, `failure`, `error`, or `aborted`. Use `--state-filter=''` to match no ProwJobs, or `--state-filter='*'` to match every ProwJob, including those with no state yet. Omitting the flag selects the four terminal states: `success,failure,error,aborted`.

This runs in **dry-run mode by default**. It reads both clusters and logs the creates and updates it would make. Add `--dry-run=false` to apply them. Interrupt the command to stop watching.

Each kubeconfig's current context selects its cluster. Both namespaces must already exist. The source credentials need permission to list and watch ProwJobs; the destination credentials need `get`, plus `create` and `update` in live mode.

The copy keeps the job's name, spec, status, labels, and annotations. If that name already exists at the destination, the mirror replaces those fields when they differ. Kubernetes identity and lifecycle metadata, such as UIDs, resource versions, owner references, and finalizers, stay local to each cluster.

## Container image

From the repository root, build the Linux binary, package it, and check the image's entrypoint:

```sh
mkdir -p _output/pj-migrate-image
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o _output/pj-migrate-image/pj-migrate ./cmd/pj-migrate
podman build --platform linux/amd64 -f images/pj-migrate/Dockerfile -t pj-migrate:local _output/pj-migrate-image
podman run --rm pj-migrate:local --help
```

To mirror jobs, mount the kubeconfigs read-only and pass their paths inside the container to `--src-kubeconfig` and `--dst-kubeconfig`.
