"""Secrets reach the scheduler CLI without the command line.

Each secret-bearing option also reads from an environment variable and
from a ``--...-file`` option. A value typed on the command line still
works, and prints a one-line warning to stderr; a value from the
environment or a file prints none.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner
from z4j_scheduler.cli import app

TOKEN = "tok-123-abc"
WARNING = "on the command line is visible to other local users"
CLEAN_ENV = {
    "Z4J_SCHEDULER_BRAIN_API_TOKEN": None,
    "Z4J_SCHEDULER_METRICS_AUTH_TOKEN": None,
    "Z4J_SCHEDULER_IMPORT_REDIS_URL": None,
    "Z4J_SCHEDULER_IMPORT_JOBSTORE_URL": None,
    "Z4J_SCHEDULER_LEADER_PG_DSN": None,
}


class _Resp:
    status_code = 200
    content = b"[]"

    def __init__(self, payload: Any) -> None:
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> Any:
        return self._payload


@pytest.fixture
def sent_headers(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, str]]:
    import httpx

    seen: list[dict[str, str]] = []

    def get(_url: str, *, headers: dict[str, str], **_kw: Any) -> _Resp:
        seen.append(dict(headers))
        return _Resp([])

    monkeypatch.setattr(httpx, "get", get)
    return seen


def _invoke(args: list[str], **env: str | None) -> Any:
    return CliRunner().invoke(app, args, env={**CLEAN_ENV, **env})


def test_api_token_on_argv_works_and_warns(sent_headers: list[dict[str, str]]) -> None:
    result = _invoke(["schedules", "list", "--project", "p", "--api-token", TOKEN])
    assert result.exit_code == 0, result.output
    assert sent_headers == [{"Authorization": f"Bearer {TOKEN}"}]
    warnings = [line for line in result.output.splitlines() if WARNING in line]
    assert len(warnings) == 1
    assert "--api-token" in warnings[0]
    assert "Z4J_SCHEDULER_BRAIN_API_TOKEN or --api-token-file" in warnings[0]
    assert TOKEN not in warnings[0]


def test_api_token_from_env_is_quiet(sent_headers: list[dict[str, str]]) -> None:
    result = _invoke(["schedules", "list", "--project", "p"], Z4J_SCHEDULER_BRAIN_API_TOKEN=TOKEN)
    assert result.exit_code == 0, result.output
    assert sent_headers == [{"Authorization": f"Bearer {TOKEN}"}]
    assert WARNING not in result.output


def test_api_token_file_is_read_and_wins(
    sent_headers: list[dict[str, str]], tmp_path: Path
) -> None:
    secret = tmp_path / "token"
    secret.write_text(f"{TOKEN}\n", encoding="utf-8")
    result = _invoke(
        ["schedules", "list", "--project", "p", "--api-token-file", str(secret)],
        Z4J_SCHEDULER_BRAIN_API_TOKEN="from-env",
    )
    assert result.exit_code == 0, result.output
    assert sent_headers == [{"Authorization": f"Bearer {TOKEN}"}]
    assert WARNING not in result.output


@pytest.mark.parametrize(
    "command",
    [
        [
            "schedules",
            "add",
            "--project",
            "p",
            "--name",
            "n",
            "--kind",
            "cron",
            "--expression",
            "* * * * *",
            "--task-name",
            "t",
        ],
        ["schedules", "list", "--project", "p"],
        ["schedules", "trigger", "--project", "p", "--name", "n"],
        ["schedules", "disable", "--project", "p", "--name", "n"],
        ["schedules", "enable", "--project", "p", "--name", "n"],
        ["schedules", "edit", "--project", "p", "--name", "n"],
        ["schedules", "history", "--project", "p", "--name", "n"],
        ["import", "--from", "cron", "--project", "p", "--crontab", "x", "--task-prefix", "t"],
        ["export", "--to", "cron", "--project", "p"],
    ],
)
def test_every_token_command_has_the_file_option(command: list[str]) -> None:
    result = _invoke([*command, "--help"])
    assert result.exit_code == 0, result.output
    assert "--api-token-file" in result.output


def test_unreadable_or_empty_file_names_the_file_not_a_value(tmp_path: Path) -> None:
    missing = tmp_path / "absent"
    result = _invoke(["schedules", "list", "--project", "p", "--api-token-file", str(missing)])
    assert result.exit_code == 2
    assert "absent" in result.output

    empty = tmp_path / "empty"
    empty.write_text("\n", encoding="utf-8")
    result = _invoke(["schedules", "list", "--project", "p", "--api-token-file", str(empty)])
    assert result.exit_code == 2
    # The error box wraps long paths; read its words, not its lines.
    words = " ".join(result.output.replace("\u2502", " ").split())
    assert "is empty" in words


def test_info_token_argv_warns_and_file_does_not(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import httpx

    seen: list[dict[str, str]] = []

    def get(_url: str, *, headers: dict[str, str], **_kw: Any) -> _Resp:
        seen.append(dict(headers))
        return _Resp({"subsystems": {}})

    monkeypatch.setattr(httpx, "get", get)

    result = _invoke(["info", "--token", TOKEN])
    assert result.exit_code == 0, result.output
    assert sum(WARNING in line for line in result.output.splitlines()) == 1
    assert "Z4J_SCHEDULER_METRICS_AUTH_TOKEN or --token-file" in result.output

    secret = tmp_path / "info-token"
    secret.write_text(TOKEN, encoding="utf-8")
    result = _invoke(["info", "--token-file", str(secret)])
    assert result.exit_code == 0, result.output
    assert WARNING not in result.output
    assert seen == [{"Authorization": f"Bearer {TOKEN}"}] * 2


def _capture_import(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    from z4j_scheduler import cli

    captured: dict[str, Any] = {}

    def fake_import(**kwargs: Any) -> list[Any]:
        captured.update(kwargs)
        return []

    monkeypatch.setattr(cli, "_do_import", fake_import)
    return captured


def test_redis_url_with_password_on_argv_warns(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _capture_import(monkeypatch)
    url = "redis://:pw-xyz@redis.internal:6379/0"
    result = _invoke(["import", "--from", "rq", "--project", "p", "--redis-url", url, "--dry-run"])
    assert result.exit_code == 0, result.output
    assert captured["redis_url"] == url
    warnings = [line for line in result.output.splitlines() if WARNING in line]
    assert len(warnings) == 1
    assert "Z4J_SCHEDULER_IMPORT_REDIS_URL or --redis-url-file" in warnings[0]
    assert "pw-xyz" not in warnings[0]


def test_redis_url_without_password_on_argv_is_quiet(monkeypatch: pytest.MonkeyPatch) -> None:
    captured = _capture_import(monkeypatch)
    result = _invoke(
        [
            "import",
            "--from",
            "rq",
            "--project",
            "p",
            "--redis-url",
            "redis://redis.internal:6379/0",
            "--dry-run",
        ]
    )
    assert result.exit_code == 0, result.output
    assert captured["redis_url"] == "redis://redis.internal:6379/0"
    assert WARNING not in result.output


def test_import_urls_from_env_and_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    captured = _capture_import(monkeypatch)
    result = _invoke(
        ["import", "--from", "rq", "--project", "p", "--dry-run"],
        Z4J_SCHEDULER_IMPORT_REDIS_URL="redis://:pw@env-host/0",
    )
    assert result.exit_code == 0, result.output
    assert captured["redis_url"] == "redis://:pw@env-host/0"
    assert WARNING not in result.output

    store = tmp_path / "jobstore-url"
    store.write_text("postgresql://u:pw@db/aps\n", encoding="utf-8")
    result = _invoke(
        [
            "import",
            "--from",
            "apscheduler",
            "--project",
            "p",
            "--jobstore-url-file",
            str(store),
            "--dry-run",
        ]
    )
    assert result.exit_code == 0, result.output
    assert captured["jobstore_url"] == "postgresql://u:pw@db/aps"
    assert WARNING not in result.output


def test_doctor_dsn_has_env_and_file_options() -> None:
    result = _invoke(["doctor", "--help"])
    assert result.exit_code == 0, result.output
    assert "--leader-pg-dsn-file" in result.output
    assert "Z4J_SCHEDULER_LEADER_PG_DSN" in result.output


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("postgresql://u:secret@db:5432/z", True),
        ("host=db user=u password=secret dbname=z", True),
        ("postgresql://db/z?password=secret", True),
        ("redis://:secret@r:6379/0", True),
        ("postgresql://u@db/z", False),
        ("redis://r:6379/0", False),
        ("host=db user=u dbname=z", False),
        ("postgresql://db/z?%70assword=secret", True),
        ("redis://r:6379/0?socket_timeout=1&password=secret", True),
        ("sqlite:////srv/password=notes/jobs.sqlite", False),
        ("host=db password = s3cret", True),
        ("postgresql://db/z?sslpassword=k", True),
        ("rediss://r:6379/0?ssl_password=k", True),
        ("postgresql://db/z?password=", False),
        ("host=db password=''", False),
        ("sqlite:////srv/my dir/password=notes.db", False),
    ],
)
def test_password_detection(value: str, expected: bool) -> None:
    from z4j_scheduler.cli import _url_has_password

    assert _url_has_password(value) is expected


def test_argv_check_reads_the_source_by_name_whatever_click_supplies_it() -> None:
    """Typer may carry its own Click; the source must not be compared by identity."""
    import enum

    from z4j_scheduler.cli import _came_from_argv

    class ForeignSource(enum.Enum):
        COMMANDLINE = 1
        ENVIRONMENT = 2

    class Ctx:
        def __init__(self, source: ForeignSource) -> None:
            self.source = source

        def get_parameter_source(self, _name: str) -> ForeignSource:
            return self.source

    class Param:
        name = "api_token"

    assert _came_from_argv(Ctx(ForeignSource.COMMANDLINE), Param()) is True  # type: ignore[arg-type]
    assert _came_from_argv(Ctx(ForeignSource.ENVIRONMENT), Param()) is False  # type: ignore[arg-type]


def test_a_crash_does_not_print_the_command_locals() -> None:
    from z4j_scheduler.cli import app as root
    from z4j_scheduler.cli import schedules_app

    for typer_app in (root, schedules_app):
        assert typer_app.pretty_exceptions_show_locals is False


@pytest.mark.parametrize(
    ("source", "value"),
    [
        ("file", "tok-AAAA\nsecond-BBBB"),
        ("env", "tok-AAAA\nsecond-BBBB"),
        ("env", "tok-AAAA second-BBBB "),
        ("env", "\ttok-AAAA second-BBBB"),
        ("env", "tok-AAAA\x7fsecond-BBBB"),
        ("env", "tok-AAAA-\u00e9-second-BBBB"),
    ],
)
def test_a_token_with_a_second_line_is_refused_without_quoting_it(
    tmp_path: Any, sent_headers: list[dict[str, str]], source: str, value: str
) -> None:
    if source == "file":
        secret = tmp_path / "token"
        secret.write_text(value + "\n", encoding="utf-8")
        result = _invoke(["schedules", "list", "--project", "p", "--api-token-file", str(secret)])
    else:
        result = _invoke(
            ["schedules", "list", "--project", "p"], Z4J_SCHEDULER_BRAIN_API_TOKEN=value
        )

    assert result.exit_code == 2, result.output
    # The error box wraps; read its words, not its lines.
    assert "one line" in " ".join(result.output.replace("\u2502", " ").split())
    assert "tok-AAAA" not in result.output
    assert "second-BBBB" not in result.output
    assert sent_headers == []


@pytest.mark.parametrize("value", ["correct horse battery staple", "tok-A\tB"])
def test_a_token_with_an_inner_space_is_sent_as_before(
    sent_headers: list[dict[str, str]], value: str
) -> None:
    result = _invoke(["schedules", "list", "--project", "p"], Z4J_SCHEDULER_BRAIN_API_TOKEN=value)

    assert result.exit_code == 0, result.output
    assert sent_headers == [{"Authorization": f"Bearer {value}"}]


def test_doctor_names_a_failed_database_probe_by_type_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asyncpg = pytest.importorskip("asyncpg")

    async def refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise ValueError("invalid DSN: query part 'password=SECRET-QQ&x' is malformed")

    monkeypatch.setattr(asyncpg, "connect", refuse)
    dsn = tmp_path / "dsn"
    dsn.write_text("postgresql://u@db/z?password=SECRET-QQ&x\n", encoding="utf-8")
    result = _invoke(["doctor", "--leader-pg-dsn-file", str(dsn)])

    assert "connect failed: ValueError" in result.output
    assert "SECRET-QQ" not in result.output
