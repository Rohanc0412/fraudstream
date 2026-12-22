# Infrastructure rules (deploy/, observability/, docker-compose.yml, .github/)

## Containers
- Dockerfiles in deploy/docker/<service>.Dockerfile: pinned base image tags, multi-stage, non-root
  user, no secrets in layers, hadolint clean. Build for linux/amd64 and linux/arm64.
- docker-compose: pinned image tags, a healthcheck on every service, named volumes (bind mounts of
  large host folders are slow on Windows).

## Kubernetes (deploy/k8s)
- Shared manifests in base/; environment differences only as patches in overlays/kind and
  overlays/aws. Never copy a manifest between overlays.
- Every container: resource requests and limits, liveness and readiness probes, runAsNonRoot,
  readOnlyRootFilesystem where possible. Resource names fraudstream-<component>.

## Terraform (deploy/terraform)
- Reusable modules/ (main.tf, variables.tf, outputs.tf) wired from one root, envs/aws. No resource
  defined twice.
- fmt, validate, tflint and checkov clean. Every resource tagged. Least-privilege IAM: no `*`
  actions or resources. Secrets only in Parameter Store; state in S3 with use_lockfile.

## CI (.github/workflows)
- actionlint clean; pin actions to versions; no long-lived cloud keys (GitHub OIDC only).

## Scripts
- Host-side scripts are Python in scripts/. Shell is allowed only inside containers or on the EC2
  instance, and must pass shellcheck.