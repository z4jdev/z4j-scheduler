"""``import --from rq`` never decodes stored job data it cannot read safely.

Jobs are written with real RQ (``Job.create(...).to_dict()``) into a small
in-memory stand-in for the Redis client. A job stored with the default
serializer carries values that record whether they were ever decoded; the
importer must refuse that job by id, with a count, without decoding it,
in a dry run as well as a real import. Jobs stored with RQ's JSON
serializer are imported in full.
"""

from __future__ import annotations

import json
import zlib
from datetime import UTC, datetime
from typing import Any

import pytest

pytest.importorskip("redis", reason="requires z4j-scheduler[rq-import]")
pytest.importorskip("rq_scheduler", reason="requires z4j-scheduler[rq-import]")

from typer.testing import CliRunner

DECODED: list[str] = []


def _record_decode(label: str) -> str:
    DECODED.append(label)
    return label


class _Planted:
    def __init__(self, label: str) -> None:
        self.label = label

    def __reduce__(self) -> tuple[Any, tuple[str]]:
        return (_record_decode, (self.label,))


@pytest.fixture(autouse=True)
def _clear_decoded() -> None:
    DECODED.clear()


class _Redis:
    """Just enough of a Redis client for the importer and for rq-scheduler."""

    def __init__(self) -> None:
        self.zset: dict[bytes, float] = {}
        self.hashes: dict[bytes, dict[bytes, bytes]] = {}
        self.strings: set[bytes] = set()
        self.writes: list[str] = []
        self.fetched: list[bytes] = []

    @staticmethod
    def _k(key: Any) -> bytes:
        return key if isinstance(key, bytes) else str(key).encode()

    def _ordered(self) -> list[tuple[bytes, float]]:
        return sorted(self.zset.items(), key=lambda item: item[1])

    def zrange(self, name: Any, start: int, end: int, withscores: bool = False) -> list[Any]:
        assert self._k(name) == b"rq:scheduler:scheduled_jobs"
        items = self._ordered()
        return items if withscores else [k for k, _ in items]

    def zrangebyscore(
        self,
        name: Any,
        low: Any,
        high: Any,
        withscores: bool = False,
        score_cast_func: Any = float,
        start: Any = None,
        num: Any = None,
    ) -> list[Any]:
        items = self._ordered()
        return [(k, score_cast_func(s)) for k, s in items] if withscores else [k for k, _ in items]

    def _wrongtype(self, name: Any) -> None:
        if self._k(name) in self.strings:
            from redis.exceptions import ResponseError

            raise ResponseError("WRONGTYPE Operation against a key holding the wrong kind of value")

    def hstrlen(self, name: Any, key: Any) -> int:
        self._wrongtype(name)
        return len(self.hashes.get(self._k(name), {}).get(self._k(key), b""))

    def hmget(self, name: Any, keys: Any, *args: Any) -> list[bytes | None]:
        self._wrongtype(name)
        self.fetched.append(self._k(name))
        fields = [keys, *args] if isinstance(keys, str | bytes) else [*keys, *args]
        stored = self.hashes.get(self._k(name), {})
        return [stored.get(self._k(f)) for f in fields]

    def hgetall(self, name: Any) -> dict[bytes, bytes]:
        return dict(self.hashes.get(self._k(name), {}))

    def hget(self, name: Any, key: Any) -> bytes | None:
        return self.hashes.get(self._k(name), {}).get(self._k(key))

    def zrem(self, name: Any, *values: Any) -> int:
        self.writes.append("zrem")
        return 0

    def pipeline(self, *args: Any, **kwargs: Any) -> Any:  # pragma: no cover - only the old loader
        raise AssertionError("the importer must not write")


def _store(redis: _Redis, job: Any, when: datetime) -> None:
    fields: dict[bytes, bytes] = {}
    for key, value in job.to_dict().items():
        if value is None:
            continue
        plain = getattr(value, "value", value)  # an Enum stores its value, as redis-py writes it
        fields[key.encode()] = plain if isinstance(plain, bytes) else str(plain).encode()
    redis.hashes[f"rq:job:{job.id}".encode()] = fields
    redis.zset[job.id.encode()] = when.timestamp()


def _job(
    redis: _Redis,
    job_id: str,
    *,
    meta: dict[str, Any],
    json_encoded: bool,
    args: list[Any] | None = None,
    kwargs: dict[str, Any] | None = None,
) -> Any:
    from rq.job import Job
    from rq.serializers import JSONSerializer

    job = Job.create(
        "myapp.tasks.report",
        args=args or [],
        kwargs=kwargs or {},
        id=job_id,
        connection=redis,
        serializer=JSONSerializer if json_encoded else None,
    )
    job.meta.update(meta)
    return job


@pytest.fixture
def redis_with_jobs(monkeypatch: pytest.MonkeyPatch) -> _Redis:
    from redis import Redis

    redis = _Redis()
    when = datetime(2026, 12, 24, 9, 30, tzinfo=UTC)
    _store(
        redis,
        _job(
            redis,
            "cron-json",
            meta={"cron_string": "0 9 * * 1", "use_local_timezone": False},
            json_encoded=True,
            args=[7],
            kwargs={"region": "eu"},
        ),
        when,
    )
    _store(
        redis,
        _job(redis, "every-json", meta={"interval": 300, "repeat": None}, json_encoded=True),
        when,
    )
    _store(redis, _job(redis, "once-json", meta={}, json_encoded=True), when)
    _store(
        redis,
        _job(
            redis,
            "cron-default",
            meta={"cron_string": "* * * * *", "note": _Planted("meta")},
            json_encoded=False,
            args=[_Planted("args")],
        ),
        when,
    )
    redis.zset[b"no-hash"] = when.timestamp()
    monkeypatch.setattr(Redis, "from_url", staticmethod(lambda _url, **_kw: redis))
    return redis


def test_json_jobs_import_and_others_are_refused_by_id(redis_with_jobs: _Redis) -> None:
    from z4j_scheduler.importers.rq import read_rq_scheduler

    refused: list[tuple[str, str]] = []
    rows = read_rq_scheduler(redis_url="redis://localhost/0", project_slug="p", refused=refused)

    assert DECODED == []
    assert redis_with_jobs.writes == []
    by_name = {row.name: row for row in rows}
    assert set(by_name) == {"cron-json", "every-json", "once-json"}
    cron = by_name["cron-json"]
    assert (cron.kind, cron.expression, cron.task_name) == (
        "cron",
        "0 9 * * 1",
        "myapp.tasks.report",
    )
    assert (cron.args, cron.kwargs) == ([7], {"region": "eu"})
    assert (by_name["every-json"].kind, by_name["every-json"].expression) == ("interval", "300s")
    assert (by_name["once-json"].kind, by_name["once-json"].expression) == (
        "clocked",
        "2026-12-24T09:30:00+00:00",
    )
    assert dict(refused).keys() == {"cron-default", "no-hash"}
    assert "only RQ's JSON serializer is read" in dict(refused)["cron-default"]


def test_without_a_refused_list_each_refusal_is_logged(
    redis_with_jobs: _Redis, caplog: pytest.LogCaptureFixture
) -> None:
    from z4j_scheduler.importers.rq import read_rq_scheduler

    caplog.set_level("WARNING", logger="z4j.scheduler.importers.rq")
    read_rq_scheduler(redis_url="redis://localhost/0", project_slug="p")

    assert DECODED == []
    text = caplog.text
    assert "'cron-default'" in text
    assert "'no-hash'" in text
    assert "refused 2 of 5 job(s)" in text


@pytest.mark.parametrize("mode", ["--dry-run", "--verify"])
def test_cli_names_each_refused_job_counts_them_and_exits_1(
    redis_with_jobs: _Redis, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    from z4j_scheduler import cli

    monkeypatch.setattr(cli, "_print_verify_diff", lambda **_kw: None)
    result = CliRunner().invoke(
        cli.app,
        [
            "import",
            "--from",
            "rq",
            "--project",
            "p",
            "--redis-url",
            "redis://localhost:6379/0",
            mode,
        ],
    )

    assert DECODED == []
    assert result.exit_code == 1, result.output
    assert "refused 'cron-default':" in result.output
    assert "refused 'no-hash':" in result.output
    assert "refused 2 of 5 rq job(s); they were not imported" in result.output
    if mode == "--dry-run":
        assert '"name": "cron-json"' in result.output


def test_cli_push_sends_only_readable_jobs_and_exits_1(
    redis_with_jobs: _Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    from z4j_scheduler import cli
    from z4j_scheduler.importers import _core

    pushed: list[str] = []

    async def upload(self: Any, *, project_slug: str, schedules: list[Any]) -> dict[str, int]:
        pushed.extend(s.name for s in schedules)
        return {"inserted": len(schedules), "updated": 0, "unchanged": 0, "failed": 0}

    monkeypatch.setattr(_core.BrainImportClient, "upload", upload)
    result = CliRunner().invoke(
        cli.app,
        ["import", "--from", "rq", "--project", "p", "--redis-url", "redis://localhost:6379/0"],
        env={"Z4J_SCHEDULER_BRAIN_API_TOKEN": "t"},
    )

    assert DECODED == []
    assert sorted(pushed) == ["cron-json", "every-json", "once-json"]
    assert result.exit_code == 1, result.output
    assert "refused 2 of 5 rq job(s)" in result.output


def test_oversized_stored_call_is_refused_without_expanding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from redis import Redis
    from z4j_scheduler.importers.rq import read_rq_scheduler

    redis = _Redis()
    body = json.dumps(["myapp.tasks.big", None, ["x" * (4 << 20)], {}]).encode()
    redis.hashes[b"rq:job:big"] = {b"data": zlib.compress(body), b"meta": b"{}"}
    redis.zset[b"big"] = 1_800_000_000.0
    monkeypatch.setattr(Redis, "from_url", staticmethod(lambda _url, **_kw: redis))

    refused: list[tuple[str, str]] = []
    assert (
        read_rq_scheduler(redis_url="redis://localhost/0", project_slug="p", refused=refused) == []
    )
    assert refused == [("big", "the job's stored data is larger than the importer reads")]


def _read(redis: _Redis) -> tuple[list[Any], dict[str, str]]:
    from z4j_scheduler.importers.rq import read_rq_scheduler

    refused: list[tuple[str, str]] = []
    rows = read_rq_scheduler(redis_url="redis://localhost/0", project_slug="p", refused=refused)
    return rows, dict(refused)


def test_a_member_whose_key_is_not_a_hash_is_refused_by_id(redis_with_jobs: _Redis) -> None:
    redis_with_jobs.strings.add(b"rq:job:wrong-type")
    redis_with_jobs.zset[b"wrong-type"] = 1_800_000_000.0

    rows, refused = _read(redis_with_jobs)

    assert {row.name for row in rows} == {"cron-json", "every-json", "once-json"}
    assert refused["wrong-type"] == "the job's stored record is not a job hash"


@pytest.mark.parametrize(
    "meta",
    [
        {"interval": "password=hunter2"},
        {"interval": True},
        {"interval": -5},
        {"interval": float("nan")},
        {"interval": 0.5},
        {"interval": float("inf")},
        {"cron_string": 5},
        {"cron_string": ""},
        {"cron_string": "0 9 * * *", "use_local_timezone": "yes"},
    ],
)
def test_schedule_fields_of_the_wrong_type_are_refused_with_a_fixed_reason(
    redis_with_jobs: _Redis, meta: dict[str, Any]
) -> None:
    _store(
        redis_with_jobs,
        _job(redis_with_jobs, "odd", meta=meta, json_encoded=True),
        datetime(2026, 12, 24, tzinfo=UTC),
    )

    rows, refused = _read(redis_with_jobs)

    assert "odd" not in {row.name for row in rows}
    assert refused["odd"] == "the job's schedule fields are not in a shape the importer translates"
    assert "hunter2" not in repr(refused)


def test_deeply_nested_arguments_are_refused_and_the_rest_still_render(
    redis_with_jobs: _Redis,
) -> None:
    from z4j_scheduler.importers._core import render_jsonl

    deep: list[Any] = []
    current = deep
    for _ in range(300):
        nested: list[Any] = []
        current.append(nested)
        current = nested
    _store(
        redis_with_jobs,
        _job(redis_with_jobs, "deep", meta={"interval": 60}, json_encoded=True, args=[deep]),
        datetime(2026, 12, 24, tzinfo=UTC),
    )

    rows, refused = _read(redis_with_jobs)

    assert refused["deep"] == "the job's arguments nest deeper than the importer reads"
    assert render_jsonl(rows)


def test_a_truncated_compressed_call_is_refused(redis_with_jobs: _Redis) -> None:
    body = json.dumps(["myapp.tasks.cut", None, [], {}]).encode()
    redis_with_jobs.hashes[b"rq:job:cut"] = {b"data": zlib.compress(body)[:-4], b"meta": b"{}"}
    redis_with_jobs.zset[b"cut"] = 1_800_000_000.0

    _rows, refused = _read(redis_with_jobs)

    assert refused["cut"] == "the job's stored data is incomplete"


def test_an_oversized_stored_field_is_refused_without_being_fetched(
    redis_with_jobs: _Redis,
) -> None:
    redis_with_jobs.hashes[b"rq:job:huge"] = {b"data": b"[" * ((1 << 20) + 1), b"meta": b"{}"}
    redis_with_jobs.zset[b"huge"] = 1_800_000_000.0

    _rows, refused = _read(redis_with_jobs)

    assert refused["huge"] == "the job's stored data is larger than the importer reads"
    assert b"rq:job:huge" not in redis_with_jobs.fetched


def test_verify_keeps_a_refused_job_out_of_its_deletions(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from z4j_scheduler import cli
    from z4j_scheduler.importers._core import ImportedSchedule

    class _Response:
        status_code = 200

        @staticmethod
        def raise_for_status() -> None:
            return None

        @staticmethod
        def json() -> list[dict[str, Any]]:
            return [
                {"name": "kept", "source": "imported_rq", "source_hash": "x"},
                {"name": "gone", "source": "imported_rq", "source_hash": "y"},
            ]

    import httpx

    monkeypatch.setattr(httpx, "get", lambda *_a, **_kw: _Response())
    row = ImportedSchedule(
        project_slug="p",
        name="new",
        engine="rq",
        kind="interval",
        expression="60s",
        timezone="UTC",
        task_name="t",
        source="imported_rq",
    )
    cli._print_verify_diff(
        schedules=[row],
        brain_url="http://brain",
        api_token="t",
        project="p",
        refused_names={"kept"},
    )

    out = capsys.readouterr().out
    assert "DELETE: gone" in out
    assert "DELETE: kept" not in out
    assert "KEPT (refused, not imported): kept" in out


@pytest.mark.parametrize("arg", [float("nan"), float("inf"), "\ud800"])
def test_a_row_the_upload_cannot_encode_is_refused_alone(redis_with_jobs: _Redis, arg: Any) -> None:
    body = json.dumps(["myapp.tasks.odd", None, [arg], {}]).encode()
    redis_with_jobs.hashes[b"rq:job:odd"] = {
        b"data": zlib.compress(body),
        b"meta": b'{"interval": 60}',
    }
    redis_with_jobs.zset[b"odd"] = 1_800_000_000.0

    rows, refused = _read(redis_with_jobs)

    assert (
        refused["odd"]
        == "the job's arguments cannot be sent as JSON (NaN, Infinity or invalid text)"
    )
    assert {row.name for row in rows} == {"cron-json", "every-json", "once-json"}


def test_an_oversized_queue_name_is_refused_without_being_fetched(redis_with_jobs: _Redis) -> None:
    body = json.dumps(["myapp.tasks.wide", None, [], {}]).encode()
    redis_with_jobs.hashes[b"rq:job:wide"] = {
        b"data": zlib.compress(body),
        b"meta": b'{"interval": 60}',
        b"origin": b"q" * 2048,
    }
    redis_with_jobs.zset[b"wide"] = 1_800_000_000.0

    _rows, refused = _read(redis_with_jobs)

    assert refused["wide"] == "the job's stored data is larger than the importer reads"
    assert b"rq:job:wide" not in redis_with_jobs.fetched


def test_a_reply_error_other_than_wrongtype_stops_the_read(
    redis_with_jobs: _Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    from redis.exceptions import NoPermissionError

    def denied(*_args: Any) -> int:
        raise NoPermissionError("NOPERM this user has no permissions to run the 'hstrlen' command")

    monkeypatch.setattr(redis_with_jobs, "hstrlen", denied)

    with pytest.raises(RuntimeError, match="Redis: NoPermissionError"):
        _read(redis_with_jobs)


def test_a_set_larger_than_the_importer_reads_is_refused_whole(
    redis_with_jobs: _Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    from z4j_scheduler.importers import rq as rq_importer

    monkeypatch.setattr(rq_importer, "_MAX_JOBS", 2)

    with pytest.raises(RuntimeError, match="more than 2 jobs"):
        _read(redis_with_jobs)
    assert redis_with_jobs.fetched == []


def test_an_id_that_is_not_utf8_is_refused(redis_with_jobs: _Redis) -> None:
    body = json.dumps(["myapp.tasks.bin", None, [], {}]).encode()
    for raw in (b"bin-\xff", b"bin-\xfe"):
        redis_with_jobs.hashes[b"rq:job:" + raw] = {
            b"data": zlib.compress(body),
            b"meta": b'{"interval": 60}',
        }
        redis_with_jobs.zset[raw] = 1_800_000_000.0

    rows, refused = _read(redis_with_jobs)

    assert refused == {
        **{k: v for k, v in refused.items() if not k.startswith("bin-")},
        "bin-\\xff": "the job's id is not UTF-8 text",
        "bin-\\xfe": "the job's id is not UTF-8 text",
    }
    assert not any(row.name.startswith("bin-") for row in rows)


def test_the_reader_asks_for_bytes_whatever_the_url_says() -> None:
    import redis
    from redis.exceptions import RedisError
    from z4j_scheduler.importers.rq import _scheduled_snapshot

    class _Offline(redis.Redis):
        def zrange(self, *_args: Any, **_kwargs: Any) -> list[Any]:
            return []

    conn, entries = _scheduled_snapshot(
        _Offline,
        RedisError,
        "redis://localhost:6399/0?decode_responses=true",
        "rq:scheduler:scheduled_jobs",
    )

    assert entries == []
    assert conn.connection_pool.connection_kwargs["decode_responses"] is False
    assert conn.get_encoder().decode_responses is False


def test_verify_reads_every_page_and_keeps_refused_rows_when_none_were_read(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from z4j_scheduler import cli

    pages = {
        None: {
            "items": [{"name": "kept", "source": "imported_rq", "source_hash": "x"}],
            "next_cursor": "c1",
        },
        "c1": {
            "items": [
                {"name": "gone", "source": "imported_rq", "source_hash": "y"},
                {"name": "other", "source": "dashboard", "source_hash": "z"},
            ],
            "next_cursor": None,
        },
    }
    asked: list[Any] = []

    class _Response:
        def __init__(self, body: Any) -> None:
            self._body = body

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Any:
            return self._body

    def get(_url: str, **kwargs: Any) -> _Response:
        cursor = kwargs.get("params", {}).get("cursor")
        asked.append(cursor)
        return _Response(pages[cursor])

    import httpx

    monkeypatch.setattr(httpx, "get", get)
    cli._print_verify_diff(
        schedules=[],
        brain_url="http://brain",
        api_token="t",
        project="p",
        refused_names={"kept"},
        source_label="imported_rq",
    )

    out = capsys.readouterr().out
    assert asked == [None, "c1"]
    assert "KEPT (refused, not imported): kept" in out
    assert "DELETE: gone" in out
    assert "DELETE: kept" not in out
    assert "other" not in out


def test_an_overlong_id_is_refused_and_named_short(redis_with_jobs: _Redis) -> None:
    raw = b"long-" + b"x" * 4096
    redis_with_jobs.zset[raw] = 1_800_000_000.0

    _rows, refused = _read(redis_with_jobs)

    (name,) = [k for k in refused if k.startswith("long-")]
    assert refused[name] == "the job's id is longer than the importer reads"
    assert len(name) < 100
    assert not any(key.startswith(b"rq:job:long-") for key in redis_with_jobs.fetched)


@pytest.mark.parametrize(
    ("call", "origin"),
    [
        (["myapp.tasks.big", None, ["x" * (70 * 1024)], {}], b"default"),
        (["myapp.tasks." + "t" * 600, None, [], {}], b"default"),
        (["myapp.tasks.ctl", None, [], {}], b"q" * 300),
    ],
    ids=["args", "task-name", "queue"],
)
def test_a_row_the_brain_would_refuse_is_refused_alone(
    redis_with_jobs: _Redis, call: list[Any], origin: bytes
) -> None:
    redis_with_jobs.hashes[b"rq:job:odd"] = {
        b"data": zlib.compress(json.dumps(call).encode()),
        b"meta": b'{"interval": 60}',
        b"origin": origin,
    }
    redis_with_jobs.zset[b"odd"] = 1_800_000_000.0

    rows, refused = _read(redis_with_jobs)

    assert refused["odd"].startswith("the job's schedule exceeds what the brain accepts")
    assert {row.name for row in rows} == {"cron-json", "every-json", "once-json"}
