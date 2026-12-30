"""Create the local kind cluster and deploy FraudStream to it, or update a cluster that exists.

The order matters: the services first, then the Jobs that create topics and tables, then a champion
in MLflow, and last the scorer, which stops at once if any of them is missing. The host trains the
first champion on the test fixture, because no image contains the training packages.

KIND_CLUSTER_NAME names the cluster, as for kind itself; the default is fraudstream.

Usage: uv run python scripts/kind_up.py (needs Docker, kind, kubectl and .env)
"""

import json
import os
import re
import subprocess
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from dotenv import dotenv_values
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

from fraudstream.clients.mlflow import create_mlflow_client
from fraudstream.data.ingest import ingest
from fraudstream.pipelines.training_pipeline import training_pipeline, use_temporary_prefect_server
from fraudstream.registry.model_aliases import CHAMPION, ModelAliases
from fraudstream.settings import Settings
from fraudstream.training.train_baseline import load_model_config

REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFESTS = REPO_ROOT / "deploy" / "k8s"
OVERLAY = MANIFESTS / "overlays" / "kind"
CLUSTER = os.environ.get("KIND_CLUSTER_NAME", "fraudstream")
# Named in every kubectl call, so that no other cluster is ever changed.
CONTEXT = f"kind-{CLUSTER}"
NAMESPACE = "fraudstream"
IMAGES = ("scorer", "api", "mlflow", "frontend")
IMAGE_TAG = "kind"

# Port of the node on which the ingress controller listens, see kind-cluster.yaml.
INGRESS_PORT = "80/tcp"
INGRESS_NAMESPACE = "projectcontour"

STEP_LABEL = "fraudstream/step"
SETUP, APPLICATION, FIXTURE_REPLAY = "setup", "application", "fixture-replay"
SERVICES_SELECTOR = f"{STEP_LABEL} notin ({SETUP}, {APPLICATION}, {FIXTURE_REPLAY})"
# The first start also downloads the images.
ROLLOUT_TIMEOUT = "--timeout=15m"
JOB_TIMEOUT_SECONDS = 300

# Keys of each Secret, with the variable in .env that holds the value.
SECRETS = {
    "fraudstream-postgres": {"PGUSER": "POSTGRES_USER", "PGPASSWORD": "POSTGRES_PASSWORD"},
    "fraudstream-grafana": {
        "GF_SECURITY_ADMIN_USER": "GRAFANA_ADMIN_USER",
        "GF_SECURITY_ADMIN_PASSWORD": "GRAFANA_ADMIN_PASSWORD",
    },
    "fraudstream-console": {
        name: name for name in ("CONSOLE_USERNAME", "CONSOLE_PASSWORD_HASH", "CONSOLE_JWT_SECRET")
    },
}
FIXTURE_CSV = REPO_ROOT / "tests" / "fixtures" / "sparkov_small.csv"
FIXTURE_PARQUET = REPO_ROOT / "data" / "processed" / "smoke" / "transactions.parquet"
FIXTURE_TRIALS = 3


def run(*command: str) -> None:
    """Run a command from the repository root and show its output.

    Args:
        *command: Program and arguments.

    Raises:
        subprocess.CalledProcessError: If the command fails.
    """
    subprocess.run(command, cwd=REPO_ROOT, check=True)  # noqa: S603 - built in this repository


def kubectl(*arguments: str, stdin: str | None = None) -> str:
    """Run kubectl in the namespace of the kind cluster. Its errors go to the terminal.

    Args:
        *arguments: Arguments of kubectl.
        stdin: Text for its standard input.

    Returns:
        What kubectl writes to standard output.

    Raises:
        subprocess.CalledProcessError: If kubectl fails.
    """
    return subprocess.run(  # noqa: S603
        ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE, *arguments],  # noqa: S607
        cwd=REPO_ROOT,
        input=stdin,
        stdout=subprocess.PIPE,
        check=True,
        encoding="utf-8",
    ).stdout


def create_cluster() -> None:
    """Create the kind cluster unless it exists.

    Raises:
        RuntimeError: If it exists, but was made before the console had an address on this machine.
    """
    clusters = subprocess.run(
        ["kind", "get", "clusters"],  # noqa: S607
        check=True,
        stdout=subprocess.PIPE,
        encoding="utf-8",
    ).stdout.split()
    if CLUSTER not in clusters:
        run(
            "kind", "create", "cluster", f"--name={CLUSTER}",
            f"--config={MANIFESTS / 'kind-cluster.yaml'}",
        )  # fmt: skip
    elif INGRESS_PORT not in read_published_ports():
        raise RuntimeError(
            f"the cluster {CLUSTER} does not publish the port of the console, and kind can only do "
            "that for a new cluster; make kind-down deletes the old one with all its data"
        )


def read_published_ports() -> dict[str, Any]:
    """Read which ports of the cluster's node are reachable from this machine.

    Returns:
        Addresses on this machine by port of the node, such as 80/tcp.
    """
    ports: dict[str, Any] = json.loads(
        subprocess.run(  # noqa: S603
            ["docker", "inspect", "--format={{json .HostConfig.PortBindings}}",  # noqa: S607
             f"{CLUSTER}-control-plane"],
            check=True,
            stdout=subprocess.PIPE,
            encoding="utf-8",
        ).stdout
    )  # fmt: skip
    return ports


def load_images() -> None:
    """Build the images of this repository and copy them into the cluster's node."""
    names = []
    for image in IMAGES:
        name = f"fraudstream-{image}:{IMAGE_TAG}"
        # kind cannot load an image that has a provenance record next to it.
        run(
            "docker", "build", "--provenance=false", f"--tag={name}",
            f"--file=deploy/docker/{image}.Dockerfile", ".",
        )  # fmt: skip
        names.append(name)
    run("kind", "load", "docker-image", f"--name={CLUSTER}", *names)


def build_secrets(environment: Mapping[str, str | None]) -> str:
    """Write the manifest of the Secrets.

    Args:
        environment: Variables from .env.

    Returns:
        A list of Secrets as JSON.

    Raises:
        ValueError: If a variable is missing or empty.
    """
    missing = [
        name for keys in SECRETS.values() for name in keys.values() if not environment.get(name)
    ]
    if missing:
        raise ValueError(f"set {', '.join(missing)} in .env; see .env.example")
    items = [
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": secret, "namespace": NAMESPACE},
            "stringData": {key: environment[name] for key, name in keys.items()},
        }
        for secret, keys in SECRETS.items()
    ]
    return json.dumps({"apiVersion": "v1", "kind": "List", "items": items})


def apply(selector: str) -> None:
    """Apply the resources of one step.

    Args:
        selector: Label selector for them.
    """
    print(kubectl("apply", f"--kustomize={OVERLAY}", f"--selector={selector}"), end="")


def restart(deployments: set[str]) -> None:
    """Restart Deployments, which would otherwise keep the old image behind the same tag.

    Args:
        deployments: Names such as deployment.apps/fraudstream-api.
    """
    if deployments:
        kubectl("rollout", "restart", *sorted(deployments))


def wait_for_rollouts(selector: str = "") -> None:
    """Wait until Deployments and StatefulSets have all their pods ready.

    Args:
        selector: Label selector for them; empty means all.
    """
    listing = ["get", "deployments,statefulsets", "--output=name", f"--selector={selector}"]
    for name in kubectl(*listing).split():
        print(kubectl("rollout", "status", name, ROLLOUT_TIMEOUT), end="")


def run_jobs(step: str) -> None:
    """Run the Jobs of one step again and wait until they are done.

    Args:
        step: Value of the step label.

    Raises:
        RuntimeError: If a Job fails or takes too long.
    """
    selector = f"{STEP_LABEL}={step}"
    kubectl("delete", "jobs", f"--selector={selector}", "--ignore-not-found")
    apply(selector)
    deadline = time.monotonic() + JOB_TIMEOUT_SECONDS
    while True:
        jobs = json.loads(kubectl("get", "jobs", f"--selector={selector}", "--output=json"))
        states = {job["metadata"]["name"]: read_job_state(job) for job in jobs["items"]}
        if set(states.values()) == {"Complete"}:
            return
        failed = [name for name, state in states.items() if state == "Failed"]
        if failed or time.monotonic() > deadline:
            name = (failed or [name for name, state in states.items() if state != "Complete"])[0]
            raise RuntimeError(f"job {name} did not complete:\n{read_job_log(name)}")
        time.sleep(1)


def read_job_state(job: dict[str, Any]) -> str | None:
    """Tell how a Job ended.

    Args:
        job: The Job as kubectl prints it.

    Returns:
        Complete or Failed; None while it runs.
    """
    conditions = job["status"].get("conditions", [])
    ended = [c["type"] for c in conditions if c["status"] == "True"]
    return next((state for state in ended if state in ("Complete", "Failed")), None)


def read_job_log(name: str) -> str:
    """Read the end of the log of a Job.

    Args:
        name: Name of the Job.

    Returns:
        The last lines, or a note if no container has started.
    """
    try:
        return kubectl("logs", f"job/{name}", "--tail=30")
    except subprocess.CalledProcessError:
        return "it has no log"


@contextmanager
def forward_port(service: str, port: int) -> Iterator[str]:
    """Make a Service of the cluster reachable from the host until the block ends.

    Args:
        service: Name of the Service.
        port: Port of the Service.

    Yields:
        Its address on this machine, with a free port.

    Raises:
        RuntimeError: If kubectl ends without forwarding.
    """
    command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE, "port-forward"]
    command += ["--address=127.0.0.1", f"service/{service}", f":{port}"]
    with subprocess.Popen(  # noqa: S603
        command, stdout=subprocess.PIPE, encoding="utf-8"
    ) as process:
        try:
            line = process.stdout.readline() if process.stdout else ""
            match = re.search(r"127\.0\.0\.1:\d+", line)
            if match is None:
                raise RuntimeError(f"cannot forward a port to {service}: {line}")
            yield f"http://{match.group()}"
        finally:
            process.terminate()


def has_champion(client: MlflowClient, model_name: str) -> bool:
    """Tell whether the scorer has a model to start with.

    Args:
        client: Client for the MLflow server of the cluster.
        model_name: Name of the model in the registry.

    Returns:
        False also if the model is not registered at all.

    Raises:
        MlflowException: If the server gives another error.
    """
    try:
        return ModelAliases(client, model_name).get(CHAMPION) is not None
    except MlflowException as error:
        if error.error_code != "RESOURCE_DOES_NOT_EXIST":
            raise
        return False


def register_first_champion() -> None:
    """Train a small model on the test fixture and register it, unless there is a champion."""
    with forward_port("fraudstream-mlflow", 5000) as url:
        # Takes precedence over .env, which names the MLflow server of Docker Compose.
        os.environ["MLFLOW_TRACKING_URI"] = url
        settings = Settings()
        if has_champion(create_mlflow_client(settings), load_model_config().registered_model_name):
            return
        ingest([FIXTURE_CSV], FIXTURE_PARQUET, settings.card_id_salt.get_secret_value())
        with use_temporary_prefect_server():
            training_pipeline(FIXTURE_PARQUET, profile="fixture", n_trials=FIXTURE_TRIALS)


def main() -> None:
    """Create or update the cluster and everything in it."""
    secrets = build_secrets(dotenv_values(REPO_ROOT / ".env"))
    create_cluster()
    load_images()
    kubectl("apply", f"--filename={MANIFESTS / 'base' / 'namespace.yaml'}")
    kubectl("apply", "--filename=-", stdin=secrets)
    # The later --namespace wins over the one that every call has.
    kubectl("apply", "--namespace=kube-system", f"--kustomize={OVERLAY / 'metrics-server'}")
    kubectl("apply", f"--namespace={INGRESS_NAMESPACE}", f"--kustomize={OVERLAY / 'contour'}")

    old = set(kubectl("get", "deployments", "--output=name").split())
    ours = {f"deployment.apps/fraudstream-{image}" for image in IMAGES} & old
    mlflow_deployment = ours & {"deployment.apps/fraudstream-mlflow"}
    apply(SERVICES_SELECTOR)
    restart(mlflow_deployment)
    # The old scorer goes on while the services change; it is replaced only after the Jobs.
    wait_for_rollouts(SERVICES_SELECTOR)
    run_jobs(SETUP)
    register_first_champion()
    apply(f"{STEP_LABEL}={APPLICATION}")
    restart(ours - mlflow_deployment)
    wait_for_rollouts()
    for name in ("deployment/contour", "daemonset/envoy"):
        kubectl("rollout", "status", name, f"--namespace={INGRESS_NAMESPACE}", ROLLOUT_TIMEOUT)


if __name__ == "__main__":
    main()
