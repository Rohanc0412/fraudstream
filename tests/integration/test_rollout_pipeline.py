"""Integration tests: a rollout moves the traffic of a running scorer, and a rollback returns it.

The rollout flow runs with the real Redis, Postgres and MLflow, and with a Prometheus that scrapes
only the scorer of this test. The rollout keys are in the Redis database that other tests share, so
do not run it together with tests/integration/test_scoring_consumer.py.
"""

from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from threading import Event
from uuid import uuid4

import mlflow
import pandas as pd
import pytest
from prefect.testing.utilities import prefect_test_harness

from fraudstream.clients.kafka import create_kafka_producer
from fraudstream.clients.mlflow import create_selected_store_client
from fraudstream.clients.postgres import create_postgres_connection
from fraudstream.clients.redis import create_redis_client
from fraudstream.features.batch_feature_builder import compute_feature_table
from fraudstream.monitoring import metrics
from fraudstream.pipelines import rollout_pipeline as pipeline
from fraudstream.pipelines.rollout_pipeline import load_rollout_config
from fraudstream.pipelines.training_pipeline import register
from fraudstream.registry.model_aliases import CHALLENGER, CHAMPION, ModelAliases
from fraudstream.serving.model_router import (
    CANARY_PCT_KEY,
    SHADOW_KEY,
    read_rollout_controls,
    route,
)
from fraudstream.settings import Settings
from fraudstream.sim_clock import SimClock
from fraudstream.simulation import bad_challenger
from fraudstream.streaming.topics import TRANSACTIONS
from fraudstream.streaming.transaction_replayer import assign_new_ids, build_events, publish_events
from fraudstream.training.train_baseline import fit_model
from tests.fixtures.isolated_scorer import (
    REDIS_TEST_DATABASE,
    Scorer,
    run_docker,
    send,
    start_scorer,
    wait_until,
)

pytestmark = pytest.mark.integration

CONFIG = load_rollout_config()
# Transactions in the window of each step. The scorer follows a new share after up to 99 of them,
# which is up to 1.6 points of the last step.
STEP_ROWS = {0: 500, 10: 2_500, 50: 3_000, 100: 3_500}
WARM_UP_ROWS = 100
LAST_ROWS = 200
TOLERANCE = 0.02
# Below what one scorer sustains, so that latency is that of the models and not of a queue.
EVENTS_PER_SECOND = 100
# Real scorers look at the aliases every 30 s. Here, scorer and flow both use this interval.
ALIAS_POLL_SECONDS = 2
STALL_TIMEOUT_SECONDS = 10
FAST_POLLING_SCORER = f"""
from fraudstream.streaming import scoring_consumer
config = scoring_consumer.load_model_config()._replace(alias_poll_seconds={ALIAS_POLL_SECONDS})
scoring_consumer.load_model_config = lambda: config
scoring_consumer.main()
"""


def split_into_steps(transactions: pd.DataFrame) -> dict[int | str, pd.DataFrame]:
    """Give each part of the traffic its rows: before, during each step and after the rollout."""
    sizes: dict[int | str, int] = {"before": WARM_UP_ROWS, **STEP_ROWS, "after": LAST_ROWS}
    parts, first = {}, 0
    for name, size in sizes.items():
        parts[name] = transactions.iloc[first : first + size]
        first += size
    return parts


def is_share_close(part: pd.DataFrame, pct: int) -> bool:
    """Tell whether the hash sends about the wanted share of the rows to the challenger."""
    roles = [route(trans_num, pct) for trans_num in part["trans_num"]]
    return abs(roles.count(CHALLENGER) / len(roles) - pct / 100) < 0.003


@pytest.fixture
def transactions(clean: pd.DataFrame) -> pd.DataFrame:
    """Rows of the fixture, spread evenly so that each step has exactly its STEP_ROWS.

    With random IDs, the hash sends a share to the challenger that differs from canary_pct by
    chance. IDs with a share close to it leave the tolerance to what is tested: the timing.
    """
    rows = clean.head(WARM_UP_ROWS + sum(STEP_ROWS.values()) + LAST_ROWS)
    renamed = assign_new_ids(rows, uuid4().hex)
    while not all(is_share_close(split_into_steps(renamed)[pct], pct) for pct in STEP_ROWS):
        renamed = assign_new_ids(rows, uuid4().hex)
    start = clean["ts"].min()
    times: list[pd.Timestamp] = []
    for name, part in split_into_steps(renamed).items():
        days = CONFIG.shadow_days if name == 0 else CONFIG.canary_days
        end = start + timedelta(days=days)
        # Without the start, which is the last transaction of the part before.
        times.extend(pd.date_range(start, end, len(part) + 1)[1:])
        start = end
    return renamed.assign(ts=times)


@pytest.fixture
def scorer(
    transactions: pd.DataFrame, model_name: str, temporary_schema: Settings
) -> Iterator[Scorer]:
    """A scorer with version 1 as champion and version 2 as challenger."""
    ModelAliases(create_selected_store_client(), model_name).set_challenger("2")
    with start_scorer(
        transactions, model_name, temporary_schema, program=FAST_POLLING_SCORER
    ) as scorer:
        yield scorer


@pytest.fixture
def rollout_settings(
    scorer: Scorer,
    isolated_prometheus: str,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Settings]:
    """Connects the flow to the services of the scorer, and removes the rollout keys at the end."""
    server, _, _ = scorer.settings.redis_url.get_secret_value().rpartition("/")
    monkeypatch.setenv("REDIS_URL", f"{server}/{REDIS_TEST_DATABASE}")
    monkeypatch.setenv("PROMETHEUS_URL", isolated_prometheus)
    monkeypatch.setattr(pipeline, "sim_clock", SimClock())
    monkeypatch.setattr(pipeline, "load_rollout_config", lambda: CONFIG._replace(poll_seconds=0.5))
    model_config = pipeline.load_model_config()._replace(alias_poll_seconds=ALIAS_POLL_SECONDS)
    monkeypatch.setattr(pipeline, "load_model_config", lambda: model_config)
    metrics.ROLLBACKS.clear()
    settings = Settings()
    yield settings
    with create_redis_client(settings) as client:
        client.delete(CANARY_PCT_KEY, SHADOW_KEY)


def send_steadily(scorer: Scorer, transactions: pd.DataFrame) -> None:
    """Send evenly spaced transactions at EVENTS_PER_SECOND."""
    times = transactions["ts"]
    simulated_seconds = (times.iloc[-1] - times.iloc[0]).total_seconds()
    speed = simulated_seconds / (len(transactions) / EVENTS_PER_SECOND)
    producer = create_kafka_producer(scorer.settings)
    publish_events(build_events(transactions), producer, scorer.topic(TRANSACTIONS), speed)


def send_when_step_starts(
    scorer: Scorer,
    parts: dict[int | str, pd.DataFrame],
    is_over: Event,
    pcts: Iterable[int] = tuple(STEP_ROWS),
) -> None:
    """Send the traffic of each step once the flow has started it, until the rollout is over.

    The last transaction of a step moves event time to its end. It waits until the others are
    scored: a scorer with a backlog handles the partitions one after the other, so its latest
    decision can be days ahead of transactions that are still waiting.
    """

    def has_started(pct: int) -> bool:
        with create_postgres_connection(scorer.settings) as connection:
            row = connection.execute(
                "SELECT 1 FROM rollout_events"
                " WHERE step IN ('shadow', 'canary') AND pct = %s AND result = 'started'",
                (pct,),
            ).fetchone()
        return row is not None

    for pct in pcts:
        wait_until(
            lambda pct=pct: is_over.is_set() or has_started(pct), f"start of the step with {pct}%"
        )
        if is_over.is_set():
            return
        send_steadily(scorer, parts[pct].iloc[:-1])
        scorer.wait_until_idle()
        send(scorer, parts[pct].iloc[-1:])


def test_rollout_shifts_traffic_step_by_step_and_promotes(
    scorer: Scorer, rollout_settings: Settings, transactions: pd.DataFrame, model_name: str
) -> None:
    parts = split_into_steps(transactions)
    send(scorer, parts["before"])
    scorer.wait_until_idle()

    is_over = Event()
    with prefect_test_harness(), ThreadPoolExecutor(1) as executor:
        sending = executor.submit(send_when_step_starts, scorer, parts, is_over)
        try:
            is_promoted = pipeline.rollout_pipeline(model_name)
        finally:
            is_over.set()
        sending.result()
    send(scorer, parts["after"])
    scorer.wait_until_idle()

    with create_postgres_connection(scorer.settings) as connection:
        events = connection.execute(
            "SELECT step, pct, result, time, metrics FROM rollout_events ORDER BY id"
        ).fetchall()
        decisions = pd.DataFrame(
            connection.execute("SELECT ts, model_role, model_version FROM decisions").fetchall(),
            columns=["ts", "model_role", "model_version"],
        )
    history = [(step, pct, result) for step, pct, result, _, _ in events]
    assert is_promoted, events
    assert history == [
        *(("shadow", 0, "started"), ("shadow", 0, "passed")),
        *(("canary", 10, "started"), ("canary", 10, "passed")),
        *(("canary", 50, "started"), ("canary", 50, "passed")),
        *(("canary", 100, "started"), ("canary", 100, "completed")),
        *(("promote", 100, "started"), ("promote", 0, "promoted")),
    ]
    starts = {pct: time for step, pct, result, time, _ in events[:8] if result == "started"}
    measured = {pct: metrics for _, pct, result, _, metrics in events[:8] if metrics is not None}
    for pct, start in starts.items():
        days = CONFIG.shadow_days if pct == 0 else CONFIG.canary_days
        in_step = decisions["ts"].gt(start) & decisions["ts"].le(start + timedelta(days=days))
        share = (decisions.loc[in_step, "model_role"] == CHALLENGER).mean()
        assert in_step.sum() == STEP_ROWS[pct]
        assert abs(share - pct / 100) <= TOLERANCE, (pct, share)
        assert measured[pct]["challenger_share"] == pytest.approx(share)

    aliases = ModelAliases(create_selected_store_client(), model_name)
    assert aliases.get(CHAMPION) == "2"
    with create_redis_client(rollout_settings) as client:
        assert read_rollout_controls(client) == (0, False)
    # Once version 2 has taken over, no transaction goes back to version 1.
    after = decisions[decisions["ts"] > parts[100]["ts"].max()]
    assert len(after) == LAST_ROWS
    assert set(after["model_version"]) == {"2"}


def read_history(settings: Settings) -> list[tuple[str, int, str, str | None]]:
    """Step, share, result and reason of every change."""
    with create_postgres_connection(settings) as connection:
        return connection.execute(
            "SELECT step, pct, result, reason FROM rollout_events ORDER BY id"
        ).fetchall()


def read_roles(settings: Settings, start: datetime) -> list[str]:
    """Roles that decided the transactions after a time, in event time."""
    with create_postgres_connection(settings) as connection:
        rows = connection.execute(
            "SELECT model_role FROM decisions WHERE ts > %s", (start,)
        ).fetchall()
    return [role for (role,) in rows]


def test_forced_bad_challenger_is_rolled_back_at_ten_percent(
    scorer: Scorer,
    rollout_settings: Settings,
    transactions: pd.DataFrame,
    model_name: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parts = split_into_steps(transactions)
    # The demo has no shadow step, so its days pass before the rollout.
    send(scorer, pd.concat([parts["before"], parts[0]]))
    scorer.wait_until_idle()
    aliases = ModelAliases(create_selected_store_client(), model_name)
    champion = aliases.get(CHAMPION)
    # The run belongs to the experiment of the test, and the port is free while a demo runs.
    model_config = pipeline.load_model_config()._replace(experiment_name=model_name)
    monkeypatch.setattr(bad_challenger, "load_model_config", lambda: model_config)
    port_path = tmp_path / "monitoring.yaml"
    port_path.write_text("metrics: { rollout_port: 0, last_scrape_seconds: 0 }", encoding="utf-8")
    monkeypatch.setattr(
        pipeline,
        "serve_rollout_metrics",
        lambda name: metrics.serve_rollout_metrics(name, port_path),
    )
    monkeypatch.setattr(
        pipeline, "wait_for_last_scrape", lambda: metrics.wait_for_last_scrape(port_path)
    )

    is_over = Event()
    with prefect_test_harness(), ThreadPoolExecutor(1) as executor:
        sending = executor.submit(send_when_step_starts, scorer, parts, is_over, [10])
        try:
            bad_challenger.main(["--config", "config/demo.yaml", "--model-name", model_name])
        finally:
            is_over.set()
        sending.result()
    send(scorer, parts["after"])
    scorer.wait_until_idle()

    assert read_history(scorer.settings) == [
        ("canary", 10, "started", None),
        ("canary", 10, "failed", None),
        ("stop", 0, "rolled_back", "decline_rate"),
    ]
    challenger = aliases.get(CHALLENGER)
    assert aliases.get(CHAMPION) == champion
    assert challenger is not None
    assert int(challenger) > 2
    with create_redis_client(rollout_settings) as client:
        assert read_rollout_controls(client) == (0, False)
    assert metrics.ROLLBACKS.labels("decline_rate")._value.get() == 1
    during = read_roles(scorer.settings, parts[0]["ts"].max())
    assert CHALLENGER in during
    # The scorer reads the controls every 100 transactions, so the change is late by up to 99.
    after = read_roles(scorer.settings, parts["after"]["ts"].iloc[99])
    assert set(after) == {CHAMPION}


def test_challenger_that_crashes_the_scorer_is_rolled_back_as_stalled(
    scorer: Scorer,
    rollout_settings: Settings,
    transactions: pd.DataFrame,
    model_name: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    parts = split_into_steps(transactions)
    send(scorer, parts["before"])
    scorer.wait_until_idle()
    aliases = ModelAliases(create_selected_store_client(), model_name)
    champion = aliases.get(CHAMPION)
    # It loads, but cannot score: it was trained on one column only.
    rows = compute_feature_table(transactions.head(1_000))
    booster = fit_model(rows[["amt"]], rows["is_fraud"], {"num_boost_round": 1})
    experiment = create_selected_store_client().get_experiment_by_name(model_name)
    assert experiment is not None
    with mlflow.start_run(experiment_id=experiment.experiment_id):
        tags = {"decline_threshold": "0.5", "review_threshold": "0.1"}
        aliases.set_challenger(register.fn(booster, model_name, tags))
    config = CONFIG._replace(poll_seconds=0.5, stall_timeout_seconds=STALL_TIMEOUT_SECONDS)
    monkeypatch.setattr(pipeline, "load_rollout_config", lambda: config)
    Event().wait(2 * ALIAS_POLL_SECONDS)  # Until the scorer has loaded it.

    with prefect_test_harness(), ThreadPoolExecutor(1) as executor:
        # The demo mode, because the shadow step would find the errors.
        rollout = executor.submit(pipeline.rollout_pipeline, model_name, None, True)
        wait_until(lambda: bool(read_history(scorer.settings)), "start of the canary")
        send(scorer, parts[0])
        is_promoted = rollout.result()
    is_running_after_crash = scorer.inspect("{{.State.Running}}")
    # Docker Compose restarts the real scorer by itself; a container of a test stays down.
    run_docker("start", scorer.container)
    scorer.wait_until_healthy()
    scorer.wait_until_idle()

    assert not is_promoted
    assert is_running_after_crash == "false"
    assert read_history(scorer.settings) == [
        ("canary", 10, "started", None),
        ("stop", 0, "rolled_back", "scorer_stalled"),
    ]
    assert aliases.get(CHAMPION) == champion
    with create_redis_client(rollout_settings) as client:
        assert read_rollout_controls(client) == (0, False)
    assert metrics.ROLLBACKS.labels("scorer_stalled")._value.get() == 1
    # The transaction that crashed the scorer is decided too, now by the champion.
    assert scorer.count_decisions()[0] == WARM_UP_ROWS + STEP_ROWS[0]
    assert set(read_roles(scorer.settings, transactions["ts"].min())) == {CHAMPION}
