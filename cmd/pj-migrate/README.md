# pj-migrate

`pj-migrate` watches one source namespace and copies ProwJobs that match all three filters into a destination namespace. It picks up matching jobs at startup and creates or updates their copies as matching events arrive. If a source job stops matching, its destination copy is kept.

```sh
pj-migrate --src-kubeconfig /path/to/source.kubeconfig --src-namespace ci \
  --dst-kubeconfig /path/to/destination.kubeconfig --dst-namespace ci-archive \
  --state-filter=failure,error --job-filter='^pull-ci-' --pj-type-filter=presubmit
```

The example mirrors presubmits whose job name starts with `pull-ci-` and whose state is `failure` or `error`.

| Flag | Matches | Default |
| --- | --- | --- |
| `--state-filter` | `status.state`: a comma-separated list of `scheduling`, `triggered`, `pending`, `success`, `failure`, `error`, or `aborted`. `*` matches any state. | `success,failure,error,aborted` |
| `--job-filter` | `spec.job`: a Go regular expression. Use `^` and `$` to match a whole name. | `.*` (any name) |
| `--pj-type-filter` | `spec.type`: a comma-separated list of exact strings, such as `presubmit,periodic`. `*` matches any type. | `*` |

An explicitly empty value for any filter (for example, `--job-filter=''`) matches no ProwJobs for mirroring.

Every `--delete-interval` (default `3m`), the controller compares the two namespace caches. For each name found only at the destination, it reads the source API directly and deletes the destination job only if the source responds `NotFound`. **Cleanup applies to all destination ProwJobs**, including jobs the mirror did not create, even when `--state-filter=''`.

This runs in **dry-run mode by default**. It reads both clusters and logs the creates, updates, and deletions it would make. Add `--dry-run=false` to apply them. Interrupt the command to stop watching.

Each kubeconfig's current context selects its cluster. Both namespaces must already exist. The source credentials need `get`, `list`, and `watch` on ProwJobs. The destination credentials need `list` and `watch`, plus `create`, `update`, and `delete` in live mode.

The copy keeps the job's name, spec, status, labels, and annotations, and sets the marker label `ci.openshift.io/pj-migrate: ""`. Override the marker key with `--label`. If the job already exists at the destination, the mirror updates those fields when they differ. Kubernetes identity and lifecycle metadata, such as UIDs, resource versions, owner references, and finalizers, stay local to each cluster.

## Container image

From the repository root, build the Linux binary, package it, and check the image's entrypoint:

```sh
mkdir -p _output/pj-migrate-image
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o _output/pj-migrate-image/pj-migrate ./cmd/pj-migrate
podman build --platform linux/amd64 -f images/pj-migrate/Dockerfile -t pj-migrate:local _output/pj-migrate-image
podman run --rm pj-migrate:local --help
```

To mirror jobs, mount the kubeconfigs read-only and pass their paths inside the container to `--src-kubeconfig` and `--dst-kubeconfig`.
