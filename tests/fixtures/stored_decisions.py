"""Store decisions for tests of whatever reads them, without a scorer.

The statement and the order of its values are the scorer's own, so a new column of the decisions
table needs no change here or in a test.
"""

from collections.abc import Iterable

import psycopg

from fraudstream.data.event_models import DecisionEvent
from fraudstream.streaming.scoring_consumer import INSERT_DECISION, make_decision_row


def insert_decisions(connection: psycopg.Connection, decisions: Iterable[DecisionEvent]) -> None:
    """Store decisions in one transaction and one batch, which is faster than a write for each."""
    with connection.transaction(), connection.cursor() as cursor:
        cursor.executemany(INSERT_DECISION, [make_decision_row(entry) for entry in decisions])
