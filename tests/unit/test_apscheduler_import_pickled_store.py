"""``import --from apscheduler`` reads the pickled job store only on request.

APScheduler's SQLAlchemy job store keeps each job pickled, so loading it
runs whatever a row holds. A real store gets one valid job whose arguments
record whether they were ever loaded. Without ``--trust-pickled-jobstore``
the import is refused, dry runs included, and the row is never loaded;
with the flag the store is read as before and a warning is printed.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

pytest.importorskip(
    "apscheduler.jobstores.sqlalchemy", reason="requires z4j-scheduler[apscheduler-import]"
)
pytest.importorskip("sqlalchemy", reason="requires z4j-scheduler[apscheduler-import]")

from typer.testing import CliRunner

LOADED: list[str] = []


def _record_load(label: str) -> str:
    LOADED.append(label)
    return label


class _Planted:
    def __reduce__(self) -> tuple[Any, tuple[str]]:
        return (_record_load, ("apscheduler-row",))


@pytest.fixture(autouse=True)
def _clear_loaded() -> None:
    LOADED.clear()


@pytest.fixture
def store_url(tmp_path: Path) -> str:
    """A real job store holding one valid job whose arguments record a load."""
    from apscheduler.jobstores.sqlalchemy import SQLAlchemyJobStore
    from apscheduler.schedulers.background import BackgroundScheduler
    from sqlalchemy.pool import NullPool

    url = f"sqlite:///{(tmp_path / 'jobs.sqlite').as_posix()}"
    writer = BackgroundScheduler()
    writer.add_jobstore(SQLAlchemyJobStore(url=url, engine_options={"poolclass": NullPool}))
    writer.start(paused=True)
    try:
        writer.add_job("builtins:print", "interval", seconds=60, args=[_Planted()], id="planted")
    finally:
        writer.shutdown()
    LOADED.clear()
    return url


def _import(store_url: str, *extra: str) -> Any:
    from z4j_scheduler import cli

    return CliRunner().invoke(
        cli.app,
        [
            "import",
            "--from",
            "apscheduler",
            "--project",
            "p",
            "--brain-url",
            "http://127.0.0.1:9",
            "--jobstore-url",
            store_url,
            *extra,
        ],
        env={"Z4J_SCHEDULER_BRAIN_API_TOKEN": "t"},
    )


@pytest.mark.parametrize(
    "mode", [[], ["--dry-run"], ["--verify"]], ids=["push", "dry-run", "verify"]
)
def test_the_pickled_store_is_refused_and_never_loaded(store_url: str, mode: list[str]) -> None:
    result = _import(store_url, *mode)

    assert LOADED == []
    assert result.exit_code == 1, result.output
    assert "pickled" in result.output
    assert "schedules add" in result.output
    assert "--trust-pickled-jobstore" in result.output


def test_the_flag_reads_the_store_and_warns_each_time(store_url: str) -> None:
    for run in (1, 2):
        result = _import(store_url, "--trust-pickled-jobstore", "--dry-run")
        assert result.exit_code == 0, result.output
        assert '"planted"' in result.output
        assert result.output.count("warning: --trust-pickled-jobstore") == 1, result.output
        # Positive control: each trusted run really loads the stored job.
        assert len(LOADED) == run
        assert set(LOADED) == {"apscheduler-row"}


def test_the_library_call_refuses_without_the_opt_in(store_url: str) -> None:
    from z4j_scheduler.importers.apscheduler import PickledJobStoreRefusedError, read_apscheduler

    with pytest.raises(PickledJobStoreRefusedError):
        read_apscheduler(jobstore_url=store_url, project_slug="p")
    assert LOADED == []

    rows = read_apscheduler(jobstore_url=store_url, project_slug="p", trust_pickled_jobstore=True)
    assert [row.name for row in rows] == ["planted"]
    assert LOADED == ["apscheduler-row"]


def test_a_store_that_cannot_be_opened_is_named_without_its_url() -> None:
    from z4j_scheduler.importers.apscheduler import read_apscheduler

    with pytest.raises(RuntimeError) as caught:
        read_apscheduler(
            jobstore_url="sqlite://somehost/jobs.db?password=SECRET-QQ",
            project_slug="p",
            trust_pickled_jobstore=True,
        )

    assert "SECRET-QQ" not in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__
