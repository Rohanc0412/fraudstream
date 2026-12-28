"""Show the whole life of a model in nine steps, and fail if one does not go as expected.

A clean replay, a new fraud tactic, the alert, the retraining, the rollout, the recovery, broken
messages and the rollback of a bad model. Each step runs the normal pipelines and checks its outcome
in the tables, the gauges and Prometheus. The texts come from docs/demo-guide.md. The measured times
go into docs/results.md. A demo deletes the decisions, so it refuses to start on those of other
replays.

Usage: uv run python -m scripts.run_demo [--fast] [--presenter] [--dry-run] [--reset] [--open]
(needs make up; --dry-run needs nothing)
"""

import argparse
import sys
import time
import webbrowser
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path

import yaml

from fraudstream.exceptions import DemoError
from fraudstream.settings import Settings
from scripts.demo_results import write_result
from scripts.demo_script import StepText, format_block, load_step_texts
from scripts.demo_stack import DemoStack
from scripts.demo_steps import Demo, prepare_clean_state
from scripts.demo_workspace import DEMO_CONFIG_PATH, FAST, FULL, create_workspace, load_demo_mode
from scripts.run_load_test import RESULTS_PATH, describe_machine


@contextmanager
def open_stack(mode_name: str) -> Iterator[tuple[DemoStack, Path]]:
    """Prepare the workspace of a mode and connect to the services.

    Args:
        mode_name: FULL or FAST.

    Yields:
        The system and the workspace. Its processes end with the block.
    """
    settings, mode = Settings(), load_demo_mode(mode_name)
    workspace = create_workspace(mode_name, mode, settings.card_id_salt.get_secret_value())
    stack = DemoStack(settings, workspace, mode.model_name)
    try:
        yield stack, workspace
    finally:
        stack.close()


def run_demo(mode_name: str, texts: Sequence[StepText], is_presenter: bool) -> None:
    """Run every step and write the measured values into docs/results.md.

    Args:
        mode_name: FULL or FAST.
        texts: Rows of the step table.
        is_presenter: Pause before each step until Enter is pressed.

    Raises:
        DemoError: If a step does not have its expected outcome.
    """
    started = time.monotonic()
    with open_stack(mode_name) as (stack, workspace):
        if stack.has_foreign_rows():
            raise DemoError(
                "the tables hold decisions or labels of other replays, which a demo would delete; "
                "run make demo-reset if you do not need them"
            )
        demo = Demo(mode_name, stack, workspace)
        for text, step in zip(texts, demo.steps(), strict=True):
            if is_presenter:
                paused_at = time.monotonic()
                input(f"\n{format_block(text, len(texts))}\n    Press Enter to start. ")
                demo.paused_seconds += time.monotonic() - paused_at
            now = datetime.now().astimezone()
            print(f"\n=== {now:%Y-%m-%d %H:%M:%S} Step {text.number}/{len(texts)}: {text.title}")
            step()
        minutes = (time.monotonic() - started - demo.paused_seconds) / 60
        write_result(
            RESULTS_PATH, mode_name, date.today(), demo.result(), minutes, describe_machine()
        )
    print(f"\nThe demo took {minutes:.1f} minutes. Its row in docs/results.md is updated.")


def reset_demo() -> None:
    """Restore the clean state for every mode, on demand also when the rows are not of a demo.

    Version 1 of the fast mode is trained if it is missing, which takes seconds. For the full mode
    that would take minutes, so its first run does it.
    """
    started = time.monotonic()
    with open_stack(FAST) as (stack, _workspace):
        prepare_clean_state(stack)
        stack.restore_first_champion(load_demo_mode(FULL).model_name)
    print(
        f"The state is clean after {time.monotonic() - started:.0f} s: champion v1, no decisions."
    )


def open_tabs(settings: Settings, path: Path = DEMO_CONFIG_PATH) -> None:
    """Open the pages that the presenter shows.

    Args:
        settings: Addresses of the services.
        path: YAML file with ``console_url``.
    """
    pages = {
        "Console": yaml.safe_load(path.read_text(encoding="utf-8"))["console_url"],
        "Grafana": f"{settings.grafana_url}/d/fraudstream-scoring",
        "MLflow": settings.mlflow_tracking_uri,
        "Prefect": settings.prefect_api_url.removesuffix("/api"),
    }
    for name, url in pages.items():
        if url is None:
            print(f"{name}: skipped, set console_url in config/demo.yaml once it exists")
        else:
            print(f"{name}: {url}")
            webbrowser.open(url)


def main(arguments: Sequence[str] | None = None) -> int:
    """Parse the command line and run the demo, or one of its smaller tasks.

    Args:
        arguments: Command-line arguments; None reads them from the process.

    Returns:
        0 if every step had its expected outcome, else 1.
    """
    parser = argparse.ArgumentParser(description="Show drift, retraining, rollout and rollback.")
    parser.add_argument("--fast", action="store_true", help="test fixture and short windows")
    parser.add_argument("--presenter", action="store_true", help="explain each step and wait")
    parser.add_argument("--dry-run", action="store_true", help="only print the steps")
    task = parser.add_mutually_exclusive_group()
    task.add_argument("--reset", action="store_true", help="restore a clean state, then stop")
    task.add_argument("--open", action="store_true", help="open the pages to show, then stop")
    options = parser.parse_args(arguments)

    try:
        if options.open:
            open_tabs(Settings())
        elif options.reset:
            reset_demo()
        else:
            texts = load_step_texts()
            if options.dry_run:
                print("\n\n".join(format_block(text, len(texts)) for text in texts))
            else:
                run_demo(FAST if options.fast else FULL, texts, options.presenter)
    except DemoError as error:
        print(f"\nFAILED {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
