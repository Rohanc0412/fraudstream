"""Control and watch the services and processes that the demo needs.

scripts/run_demo.py uses it to restore a clean state, to start the scorer and the pipelines with the
config of the demo, and to read what they have done. It changes only what a reset is meant to clear
and the model of the demo itself, never the model of `make train`.
"""

import os
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any, NamedTuple

import pandas as pd
from confluent_kafka import KafkaException, TopicPartition
from pydantic import SecretStr

from fraudstream.clients.kafka import create_kafka_admin_client, create_kafka_consumer
from fraudstream.clients.mlflow import select_server
from fraudstream.clients.postgres import (
    MIGRATIONS_DIR,
    apply_migrations,
    create_postgres_connection,
)
from fraudstream.clients.redis import create_redis_client
from fraudstream.exceptions import DemoError
from fraudstream.features.feature_engineering import CardState, update_state
from fraudstream.features.state_store import RedisStore
from fraudstream.monitoring.metrics import DRIFT_PORT, LABEL_PORT, fetch_pipeline_gauges
from fraudstream.pipelines.rollout_events import CHAMPION_ONLY
from fraudstream.registry.model_aliases import CHALLENGER, ModelAliases
from fraudstream.serving.model_router import write_rollout_controls
from fraudstream.settings import Settings
from fraudstream.streaming.scoring_consumer import GROUP_ID
from fraudstream.streaming.topics import TOPICS, TRANSACTIONS_DLQ, create_topics
from fraudstream.training.train_baseline import load_model_config
from scripts.demo_workspace import COMPOSE_FILE_NAME, ID_PREFIX
from scripts.kind_up import has_champion
from scripts.scorer_group import REPO_ROOT, TIMEOUT_SECONDS, GroupProgress

FIRST_VERSION = "1"
DRIFT, LABELS, TRIGGER = "drift_pipeline", "label_pipeline", "retrain_trigger"
PIPELINE_MODULES = {
    DRIFT: "fraudstream.pipelines.drift_pipeline",
    LABELS: "fraudstream.pipelines.label_pipeline",
    TRIGGER: "fraudstream.monitoring.retrain_trigger",
}
TABLES = ("decisions", "shadow_scores", "labels", "retrain_triggers", "rollout_events")
TABLES_WITH_TRANSACTIONS = ("decisions", "shadow_scores", "labels")
POLL_SECONDS = 0.2
# Starting Python with MLflow and Prefect, on a busy machine.
START_SECONDS = 90
STOP_SECONDS = 20
LOG_LINES = 15


class RolloutEvent(NamedTuple):
    """One row of rollout_events."""

    id: int
    time: datetime
    model_version: str
    step: str
    pct: int
    result: str
    reason: str | None


class DemoStack:
    """The running system, seen from the host."""

    def __init__(self, settings: Settings, workspace: Path, model_name: str) -> None:
        """Connect to every service, and create the topics and tables if they are missing.

        Args:
            settings: Connection settings.
            workspace: Folder from create_workspace.
            model_name: Registered model of the demo.
        """
        self.settings = settings
        self.model_name = model_name
        self._workspace = workspace
        self._admin = create_kafka_admin_client(settings)
        create_topics(self._admin)
        self._consumer = create_kafka_consumer(settings, GROUP_ID)
        self._progress = GroupProgress(self._consumer)
        self.connection = create_postgres_connection(settings)
        self.connection.autocommit = True
        apply_migrations(self.connection, REPO_ROOT / MIGRATIONS_DIR)
        self.redis_client = create_redis_client(settings)
        self.mlflow_client = select_server(settings)
        self.aliases = ModelAliases(self.mlflow_client, model_name)
        self._processes: dict[str, subprocess.Popen[bytes]] = {}

    def config_path(self, name: str) -> Path:
        """Find a config file of the demo.

        Args:
            name: File name without extension, such as ``monitoring``.

        Returns:
            The path in the workspace.
        """
        return self._workspace / "config" / f"{name}.yaml"

    def close(self) -> None:
        """Stop the pipelines and give all traffic to the champion. The scorer keeps running."""
        for name in list(self._processes):
            self.stop_process(name)
        write_rollout_controls(self.redis_client, CHAMPION_ONLY)
        self._consumer.close()
        self.connection.close()
        self.redis_client.close()

    # Clean state

    def has_foreign_rows(self) -> bool:
        """Tell whether the tables have transactions that no demo has sent."""
        return any(
            self.query_one(
                f"SELECT EXISTS (SELECT 1 FROM {table} WHERE NOT starts_with(trans_num, %s))",  # noqa: S608 - fixed names
                (ID_PREFIX,),
            )
            for table in TABLES_WITH_TRANSACTIONS
        )

    def reset(self) -> None:
        """Delete every decision, label, card state and waiting message, and stop the rollout.

        The scorer is stopped first, because it would store the message it is working on.
        """
        run_compose("stop", "scorer")
        self.connection.execute(f"TRUNCATE {', '.join(TABLES)}")
        self.redis_client.flushdb()
        write_rollout_controls(self.redis_client, CHAMPION_ONLY)
        self._delete_messages()
        self._delete_group()

    def restore_first_champion(self, model_name: str) -> bool:
        """Make version 1 of a demo's model the champion again and delete the later versions.

        Args:
            model_name: Registered model of one of the modes.

        Returns:
            False if the model has no version 1 yet.
        """
        if not has_champion(self.mlflow_client, model_name):
            return False
        aliases = ModelAliases(self.mlflow_client, model_name)
        found = self.mlflow_client.search_model_versions(f"name='{model_name}'")
        versions = {str(version.version) for version in found}
        if FIRST_VERSION not in versions:
            return False
        aliases.promote(FIRST_VERSION)
        if aliases.get(CHALLENGER) is not None:
            self.mlflow_client.delete_registered_model_alias(model_name, CHALLENGER)
        for version in versions - {FIRST_VERSION}:
            self.mlflow_client.delete_model_version(model_name, version)
        return True

    def train_first_champion(self) -> None:
        """Train and register version 1 with the normal training pipeline."""
        self._start("training", "fraudstream.pipelines.training_pipeline")
        self.wait_for_exit("training", timeout_seconds=60 * 60)

    def load_card_history(self, history: pd.DataFrame) -> None:
        """Give every card the state that it has after its earlier transactions.

        Without it, every card would look new in the first week, which the drift check notices.

        Args:
            history: Transactions from before the stream, in event-time order.
        """
        states: dict[str, CardState] = {}
        for card_id, ts, amt in history[["card_id", "ts", "amt"]].itertuples(index=False):
            states[card_id] = update_state({"ts": ts, "amt": amt}, states.get(card_id, CardState()))
        store = RedisStore(self.redis_client)
        for card_id, state in states.items():
            store.put(card_id, state)

    def _delete_messages(self) -> None:
        ends = [
            TopicPartition(topic.name, number, self._read_end(topic.name, number))
            for topic in TOPICS
            for number in range(topic.partitions)
        ]
        for deleted in self._admin.delete_records(ends, request_timeout=TIMEOUT_SECONDS).values():
            deleted.result()

    def _delete_group(self) -> None:
        # The broker may take a moment to notice that the scorer has left.
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while GROUP_ID in self._list_groups():
            try:
                self._admin.delete_consumer_groups([GROUP_ID])[GROUP_ID].result()
            except KafkaException:
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)

    def _list_groups(self) -> set[str]:
        groups = self._admin.list_consumer_groups(request_timeout=TIMEOUT_SECONDS).result()
        return {group.group_id for group in groups.valid}

    # Processes

    def start_scorer(self) -> None:
        """Start the scorer container with the config of the demo."""
        override = str(self._workspace / COMPOSE_FILE_NAME)
        files = ("--file", "docker-compose.yml", "--file", override)
        run_compose("up", "--detach", "--build", "--wait", "scorer", files=files)

    def start_pipelines(self) -> None:
        """Start the drift pipeline, the label pipeline and the retrain trigger.

        Raises:
            DemoError: If one of them runs already, or does not start.
        """
        for port in (DRIFT_PORT, LABEL_PORT):
            if self._is_serving(port):
                raise DemoError("stop make drift, make labels and make retrain-trigger first")
        for name, module in PIPELINE_MODULES.items():
            self._start(name, module)
        for port in (DRIFT_PORT, LABEL_PORT):
            self.wait_until(lambda port=port: self._is_serving(port), f"answer on {port}")

    def start_bad_challenger(self) -> None:
        """Start the rollout of a bad model, as `make force-bad-challenger` does."""
        config = str(REPO_ROOT / "config" / "demo.yaml")
        self._start("bad_challenger", "fraudstream.simulation.bad_challenger", "--config", config)

    def stop_process(self, name: str) -> None:
        """End a pipeline.

        Args:
            name: Its name; nothing happens if it is not running.
        """
        process = self._processes.pop(name, None)
        if process is not None:
            process.terminate()
            process.wait(STOP_SECONDS)

    def wait_for_exit(self, name: str, timeout_seconds: float) -> None:
        """Wait for a process that ends by itself.

        Args:
            name: Its name.
            timeout_seconds: Longest wait.

        Raises:
            DemoError: If it fails.
            subprocess.TimeoutExpired: If it takes too long.
        """
        process = self._processes[name]
        code = process.wait(timeout_seconds)
        del self._processes[name]
        if code != 0:
            raise DemoError(f"{name} failed:\n{self._read_log(name)}")

    def wait_until(
        self, is_done: Callable[[], bool], what: str, timeout_seconds: float = START_SECONDS
    ) -> None:
        """Wait for something that another process does.

        Args:
            is_done: Tells whether it has happened.
            what: Name of it, for the error.
            timeout_seconds: Longest wait.

        Raises:
            DemoError: If it takes too long, or one of the processes has ended.
        """
        deadline = time.monotonic() + timeout_seconds
        while not is_done():
            for name, process in self._processes.items():
                if process.poll() not in (None, 0):
                    raise DemoError(f"{name} has stopped:\n{self._read_log(name)}")
            if time.monotonic() > deadline:
                raise DemoError(f"no {what} within {timeout_seconds:.0f} s")
            time.sleep(POLL_SECONDS)

    def _start(self, name: str, module: str, *arguments: str) -> None:
        with self._log_path(name).open("wb") as log:
            self._processes[name] = subprocess.Popen(  # noqa: S603 - built in this module
                [sys.executable, "-m", module, *arguments],
                cwd=self._workspace,
                env=os.environ | export_settings(self.settings) | {"PYTHONUTF8": "1"},
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def _log_path(self, name: str) -> Path:
        return self._workspace / "logs" / f"{name}.log"

    def _read_log(self, name: str) -> str:
        path = self._log_path(name)
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join([*lines[-LOG_LINES:], f"(whole log: {path})"])

    def _is_serving(self, port: str) -> bool:
        try:
            self.read_gauges(port)
        except OSError:
            return False
        return True

    # What the system has done

    def query_one(self, statement: str, parameters: tuple[Any, ...] = ()) -> Any:
        """Run a query that gives a single value.

        Args:
            statement: SQL with one column.
            parameters: Values for its placeholders.

        Returns:
            The value of the first row; None without a row.
        """
        row = self.connection.execute(statement, parameters).fetchone()
        return None if row is None else row[0]

    def read_gauges(self, port: str) -> dict[str, float]:
        """Read the gauges of the drift or the label pipeline.

        Args:
            port: DRIFT_PORT or LABEL_PORT.

        Returns:
            Value by name, without unknown ones.

        Raises:
            OSError: If the pipeline does not answer.
        """
        return fetch_pipeline_gauges(port, self.config_path("monitoring"))

    def read_lag(self) -> int:
        """Count the messages that the scorer has not processed yet."""
        return self._progress.read_lag()

    def count_dead_letters(self) -> int:
        """Count all messages that ever went to the DLQ, also deleted ones."""
        return self._read_end(TRANSACTIONS_DLQ.name, 0)

    def read_rollout_events(self, after_id: int = 0) -> list[RolloutEvent]:
        """Read the history of the rollouts.

        Args:
            after_id: Leave out the rows up to this one.

        Returns:
            The rows, oldest first.
        """
        rows = self.connection.execute(
            "SELECT id, time, model_version, step, pct, result, reason FROM rollout_events"
            " WHERE id > %s ORDER BY id",
            (after_id,),
        ).fetchall()
        return [RolloutEvent(*row) for row in rows]

    def read_gate_result(self, retrained_at: datetime) -> tuple[str, str] | None:
        """Look up how the promotion gate judged a retraining.

        Args:
            retrained_at: Event time of the trigger.

        Returns:
            The run tags gate_result and gate_reasons; None while the training runs.
        """
        name = load_model_config(self.config_path("model")).experiment_name
        experiment = self.mlflow_client.get_experiment_by_name(name)
        finished = (
            f"params.retrained_at = '{retrained_at.isoformat()}' and attributes.status = 'FINISHED'"
        )
        runs = self.mlflow_client.search_runs([experiment.experiment_id], finished, max_results=1)
        if not runs:
            return None
        tags = runs[0].data.tags
        return tags["gate_result"], tags.get("gate_reasons", "")

    def _read_end(self, topic: str, partition: int) -> int:
        end: int = self._consumer.get_watermark_offsets(
            TopicPartition(topic, partition), timeout=TIMEOUT_SECONDS
        )[1]
        return end


def export_settings(settings: Settings) -> dict[str, str]:
    """Write the settings as environment variables, for a process that does not see .env.

    Args:
        settings: Connection settings.

    Returns:
        Value by variable name.
    """
    return {
        name.upper(): value.get_secret_value() if isinstance(value, SecretStr) else str(value)
        for name, value in settings
    }


def run_compose(*arguments: str, files: tuple[str, ...] = ()) -> None:
    """Run Docker Compose and show its output only if it fails.

    Args:
        *arguments: Command and its arguments.
        files: Options that name the Compose files; empty means docker-compose.yml.

    Raises:
        DemoError: If the command fails.
    """
    result = subprocess.run(  # noqa: S603 - built in this repository
        ["docker", "compose", *files, *arguments],  # noqa: S607
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if result.returncode != 0:
        raise DemoError(f"docker compose {' '.join(arguments)} failed:\n{result.stdout}")
