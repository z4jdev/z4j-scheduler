"""rq-scheduler importer.

rq-scheduler stores scheduled jobs in a Redis sorted set named
``rq:scheduler:scheduled_jobs``. Each member is a job-id string
whose score is the unix timestamp of the next scheduled run.
The job's full payload (callable, args, kwargs, interval, repeat,
cron string) lives at ``rq:job:<id>`` as a Redis hash.

We support the cron jobs (``cron('* * * * *', ...)``), the
recurring interval jobs (``schedule(interval=N, ...)``), and the
one-shot ``enqueue_at(...)`` jobs.

The call (function, args, kwargs) and the schedule metadata (cron
string, interval) are stored encoded with the job's serializer. The
importer reads them only when they are JSON, as RQ's JSON serializer
writes them, and never hands stored bytes to any other decoder. A job
stored any other way, or too large, or in a shape we cannot translate,
is refused by id and counted; nothing is dropped silently.

Reads happen via ``redis-py``; ``rq-scheduler`` supplies the sorted
set's name. Both are optional dependencies pulled in via the
``rq-import`` extras group; the importer raises a clear error if
either is missing.
"""

from __future__ import annotations

import json
import logging
import math
import zlib
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, NoReturn
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from z4j_core.redaction import redact_url_password

from z4j_scheduler.importers._core import ImportedSchedule

logger = logging.getLogger("z4j.scheduler.importers.rq")

_SCHEDULED_JOBS_KEY = "rq:scheduler:scheduled_jobs"
_JOB_KEY_PREFIX = "rq:job:"
# The most stored call data read per job, after inflating. A real call is
# far smaller; anything bigger is refused rather than expanded.
_MAX_CALL_BYTES = 1 << 20
# Queue names are short; a longer stored origin is refused unread.
_MAX_ORIGIN_BYTES = 1024
# A job id longer than this is refused, and named by its first characters.
_MAX_ID_BYTES = 512
# The scheduled-jobs set is read in one snapshot; a set larger than this is
# refused as a whole rather than held in memory.
_MAX_JOBS = 100_000
# Deeper argument nesting than this is refused: the schedule's rendering
# and hashing walk the arguments recursively.
_MAX_ARG_DEPTH = 32
_NOT_JSON = (
    "stored with a serializer the importer does not read (only RQ's JSON serializer is read)"
)
_NOT_TRANSLATABLE = "the job's schedule fields are not in a shape the importer translates"
_TOO_LARGE = "the job's stored data is larger than the importer reads"
_NOT_SENDABLE = "the job's arguments cannot be sent as JSON (NaN, Infinity or invalid text)"
_NOT_ACCEPTED = "the job's schedule exceeds what the brain accepts (a field too long or holding a control character)"
# The brain's per-row limits on an imported schedule, so one row it would
# refuse is refused here by id instead of failing the whole upload.
_BRAIN_FIELD_MAX = {"name": 200, "task_name": 500, "expression": 1024, "queue": 200, "timezone": 64}
_BRAIN_NO_CONTROL = ("name", "task_name", "expression")
_BRAIN_ARGS_MAX_BYTES = 64 * 1024


def read_rq_scheduler(
    *,
    redis_url: str,
    project_slug: str,
    engine: str = "rq",
    queue: str | None = None,
    default_timezone: str = "UTC",
    refused: list[tuple[str, str]] | None = None,
) -> list[ImportedSchedule]:
    """Import scheduled jobs from rq-scheduler's Redis sorted set.

    Args:
        redis_url: ``redis://host:port/db`` URL.
        project_slug: Brain project slug.
        engine: Engine name (default ``"rq"``).
        queue: Default queue name applied to schedules whose
            original job didn't pin a queue. ``None`` lets brain
            pick.
        refused: When given, each job that is not imported is appended
            as ``(job_id, reason)``. Otherwise each is logged as a warning.

    rq-scheduler records whether cron evaluation used the scheduler host's
    local timezone, but not the local zone's IANA name. ``default_timezone``
    supplies that name for local-time cron rows. Other cron rows are UTC.
    """
    try:
        from redis import Redis
        from redis.exceptions import RedisError, ResponseError
        from rq_scheduler import Scheduler
    except ImportError as exc:
        raise RuntimeError(
            "rq importer requires `pip install redis rq-scheduler`",
        ) from exc
    scheduled_key = str(getattr(Scheduler, "scheduled_jobs_key", _SCHEDULED_JOBS_KEY))

    # Every Redis read sits inside a guard, and no diagnostic repeats the URL:
    # a Redis URL can carry a password in its userinfo or its query string,
    # and redis-py's own exception text embeds the URL, so a failure printed
    # with either would leak it into a pasted log. ``Redis.from_url`` performs
    # no I/O, so the guard must cover the reads themselves.
    #
    # One-shot execution times live only in the sorted-set score. The job
    # hashes are read field by field, one job at a time: rq-scheduler's own
    # job loader decodes every stored field with the job serializer, which the
    # importer must never do for a serializer it cannot read safely.
    redis_conn, entries = _scheduled_snapshot(Redis, RedisError, redis_url, scheduled_key)

    schedules: list[ImportedSchedule] = []
    not_imported: list[tuple[str, str]] = []
    _validate_timezone(default_timezone)
    for raw_id, score in entries:
        if len(raw_id) > _MAX_ID_BYTES:
            not_imported.append(
                (_text(raw_id[:64]) + "...", "the job's id is longer than the importer reads")
            )
            continue
        job_id = _text(raw_id)
        if not _is_utf8(raw_id):
            # Replacing the bad bytes could give two jobs one name.
            not_imported.append((job_id, "the job's id is not UTF-8 text"))
            continue
        try:
            fields = _read_job_fields(redis_conn, raw_id)
        except ResponseError as exc:
            # A member whose key is not a hash refuses that job; the
            # connection is still good. Any other reply error (a missing
            # permission, say) is about the whole read, so the run stops.
            if not str(exc).startswith("WRONGTYPE"):
                _raise_read_failure(exc, RedisError)
            not_imported.append((job_id, "the job's stored record is not a job hash"))
            continue
        except Exception as exc:
            _raise_read_failure(exc, RedisError)
        sched = (
            fields
            if isinstance(fields, str)
            else _schedule_from_fields(
                job_id,
                fields,
                score,
                project_slug=project_slug,
                engine=engine,
                default_queue=queue,
                default_timezone=default_timezone,
            )
        )
        if isinstance(sched, str):
            not_imported.append((job_id, sched))
            continue
        schedules.append(sched)
    if refused is not None:
        refused.extend(not_imported)
    else:
        for job_id, reason in not_imported:
            logger.warning("z4j.scheduler.importers.rq: refused %r - %s", job_id, reason)
        if not_imported:
            logger.warning(
                "z4j.scheduler.importers.rq: refused %d of %d job(s)",
                len(not_imported),
                len(entries),
            )
    return schedules


# ---------------------------------------------------------------------------
# Internals
# ---------------------------------------------------------------------------


class _UnsupportedJobError(Exception):
    """Raised when a job uses a schedule shape we cannot translate."""


def _text(value: Any) -> str:
    if isinstance(value, bytes | bytearray):
        return bytes(value).decode("utf-8", errors="backslashreplace")
    return str(value)


def _is_utf8(value: Any) -> bool:
    if not isinstance(value, bytes | bytearray):
        return True
    try:
        bytes(value).decode("utf-8")
    except UnicodeDecodeError:
        return False
    return True


def _job_key(raw_id: Any) -> bytes | str:
    if isinstance(raw_id, bytes | bytearray):
        return _JOB_KEY_PREFIX.encode() + bytes(raw_id)
    return f"{_JOB_KEY_PREFIX}{raw_id}"


def _raise_read_failure(exc: BaseException, driver_errors: type[BaseException]) -> NoReturn:
    """Re-raise a Redis read failure without the URL or the driver's text."""
    # Only the exception TYPE is surfaced, so a RESP3 negotiation failure
    # against a pre-6.0 server would arrive as a bare "ResponseError" with
    # nothing to act on. Detect it and append our own fixed text. Not worked
    # around with protocol=2, because rq fails on the same pairing and a
    # silent fallback would hide that.
    hint = (
        ""
        if "HELLO" not in str(exc)
        else (
            "; Redis server predates 6.0 but redis-py is 6.0+, which "
            'negotiates RESP3 - pin the client: pip install "redis<6"'
        )
    )
    if isinstance(exc, driver_errors | OSError):
        # Which layer failed, not an argument's type, so RuntimeError is right.
        raise RuntimeError(  # noqa: TRY004
            f"could not connect to Redis: {type(exc).__name__}{hint}",
        ) from None
    # Anything else came from reading the jobs, not from the connection, so it
    # says so; its own text could still quote the URL, so it is not repeated.
    raise RuntimeError(
        f"connected to Redis but could not read the rq-scheduler jobs: {type(exc).__name__}",
    ) from None


def _scheduled_snapshot(
    redis_cls: Any, redis_error: type[Exception], redis_url: str, scheduled_key: str
) -> tuple[Any, list[Any]]:
    """The client and one snapshot of the scheduled-jobs set, bounded in size."""
    try:
        redis_conn = redis_cls.from_url(redis_url)
        # Stored fields are read as bytes whatever the URL asks for: the
        # call is compressed, and only the importer decides what is text.
        pool = getattr(redis_conn, "connection_pool", None)
        if pool is not None:
            pool.connection_kwargs["decode_responses"] = False
        entries = list(redis_conn.zrange(scheduled_key, 0, _MAX_JOBS, withscores=True))
    except Exception as exc:
        _raise_read_failure(exc, redis_error)
    if len(entries) > _MAX_JOBS:
        raise RuntimeError(
            f"the rq-scheduler set holds more than {_MAX_JOBS} jobs, more than the "
            "importer reads in one run; nothing was imported"
        )
    return redis_conn, entries


def _read_job_fields(redis_conn: Any, raw_id: Any) -> list[Any] | str:
    """The job's data, meta and origin fields, or the reason it is refused.

    The stored lengths are checked first, so an oversized field is refused
    without being transferred.
    """
    key = _job_key(raw_id)
    for field, limit in (
        ("data", _MAX_CALL_BYTES),
        ("meta", _MAX_CALL_BYTES),
        ("origin", _MAX_ORIGIN_BYTES),
    ):
        if int(redis_conn.hstrlen(key, field) or 0) > limit:
            return _TOO_LARGE
    return list(redis_conn.hmget(key, ["data", "meta", "origin"]))


def _inflate_call(raw: bytes) -> bytes | str:
    """RQ stores the call zlib-compressed (older rows uncompressed); bounded.

    Returns the call's bytes, or the reason it is refused.
    """
    inflater = zlib.decompressobj()
    try:
        data = inflater.decompress(raw, _MAX_CALL_BYTES)
    except zlib.error:
        return raw if len(raw) <= _MAX_CALL_BYTES else _TOO_LARGE
    if inflater.unconsumed_tail:
        return _TOO_LARGE
    if not inflater.eof:
        return "the job's stored data is incomplete"
    return data


def _json_value(raw: bytes) -> Any:
    """Parse JSON text; anything else (including bytes of other encodings) is None."""
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        return None


def _nesting_depth_exceeds(value: Any, limit: int) -> bool:
    """True when lists and dicts nest deeper than ``limit``; iterative."""
    stack: list[tuple[Any, int]] = [(value, 0)]
    while stack:
        item, depth = stack.pop()
        if isinstance(item, list | dict):
            if depth >= limit:
                return True
            children = item.values() if isinstance(item, dict) else item
            stack.extend((child, depth + 1) for child in children)
    return False


def _job_from_json_fields(job_id: str, fields: Any) -> SimpleNamespace | str:
    """A job read from JSON-encoded fields only, or the reason it is refused."""
    raw_data, raw_meta, raw_origin = [*list(fields), None, None, None][:3]
    if not raw_data:
        return "the job's stored data is missing"
    if not isinstance(raw_data, bytes | bytearray):
        raw_data = str(raw_data).encode()
    call_bytes = _inflate_call(bytes(raw_data))
    if isinstance(call_bytes, str):
        return call_bytes
    call = _json_value(call_bytes)
    if raw_meta is None:
        # RQ leaves the field out when the meta is empty.
        meta: Any = {}
    else:
        meta_bytes = raw_meta if isinstance(raw_meta, bytes | bytearray) else str(raw_meta).encode()
        meta = _json_value(bytes(meta_bytes)) if len(meta_bytes) <= _MAX_CALL_BYTES else None
    if not (
        isinstance(call, list)
        and len(call) == 4
        and isinstance(call[0], str)
        and call[1] is None
        and isinstance(call[2], list)
        and isinstance(call[3], dict)
        and isinstance(meta, dict)
    ):
        return _NOT_JSON
    if _nesting_depth_exceeds(call[2], _MAX_ARG_DEPTH) or _nesting_depth_exceeds(
        call[3], _MAX_ARG_DEPTH
    ):
        return "the job's arguments nest deeper than the importer reads"
    if not _schedule_meta_is_valid(meta):
        return _NOT_TRANSLATABLE
    return SimpleNamespace(
        id=job_id,
        func_name=call[0],
        args=call[2],
        kwargs=call[3],
        origin=_text(raw_origin) if raw_origin else None,
        meta=meta,
    )


def _schedule_from_fields(
    job_id: str,
    fields: list[Any],
    score: Any,
    *,
    project_slug: str,
    engine: str,
    default_queue: str | None,
    default_timezone: str,
) -> ImportedSchedule | str:
    """One job's schedule, or the fixed reason it is refused."""
    job = _job_from_json_fields(job_id, fields)
    if isinstance(job, str):
        return job
    try:
        sched = _job_to_schedule(
            job=job,
            project_slug=project_slug,
            engine=engine,
            default_queue=default_queue,
            default_timezone=default_timezone,
            scheduled_time=datetime.fromtimestamp(float(score), tz=UTC),
            scheduled_time_is_utc=True,
        )
    except _UnsupportedJobError as exc:
        # Our own fixed texts; they quote nothing from the job.
        return str(exc)
    except (TypeError, ValueError, OverflowError, OSError, RecursionError):
        # Exception text could quote stored values, so the reason is fixed.
        return _NOT_TRANSLATABLE
    try:
        # The row must survive the encoding the upload uses (no NaN or
        # Infinity, text that encodes as UTF-8), or one job would fail the
        # whole push.
        json.dumps(sched.to_dict(), allow_nan=False, ensure_ascii=False).encode("utf-8")
    except (TypeError, ValueError, RecursionError):
        return _NOT_SENDABLE
    if not _brain_accepts(sched):
        return _NOT_ACCEPTED
    return sched


def _brain_accepts(sched: ImportedSchedule) -> bool:
    for field, limit in _BRAIN_FIELD_MAX.items():
        value = getattr(sched, field)
        if value is not None and len(value) > limit:
            return False
    for field in _BRAIN_NO_CONTROL:
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in getattr(sched, field)):
            return False
    return all(
        len(json.dumps(value, default=str).encode("utf-8")) <= _BRAIN_ARGS_MAX_BYTES
        for value in (sched.args, sched.kwargs)
    )


def _schedule_meta_is_valid(meta: dict[str, Any]) -> bool:
    """The schedule fields rq-scheduler writes, each of the type it writes."""
    cron_string = meta.get("cron_string")
    if cron_string is not None and not (isinstance(cron_string, str) and cron_string.strip()):
        return False
    interval = meta.get("interval")
    if interval is not None and not _is_whole_seconds(interval):
        return False
    local = meta.get("use_local_timezone")
    return local is None or isinstance(local, bool)


def _is_whole_seconds(value: Any) -> bool:
    """A positive whole number of seconds, as rq-scheduler stores an interval."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value >= 1
    return isinstance(value, float) and math.isfinite(value) and value.is_integer() and value >= 1


def _redact_redis_url(url: str) -> str:
    """Replace the password in a Redis URL with ``***``.

    Operators paste import output, tracebacks included, into CI logs, issue
    trackers and chat. A Redis URL is a connection-string primary and often
    carries credentials, which must not appear in anything we surface.

    Delegates to ``z4j_core``. This was a private copy, and while it was the
    only one the same URL was being logged verbatim from the rq worker
    bootstrap in another package, which could not import it. One redactor,
    one place.
    """
    return redact_url_password(url)


def _job_to_schedule(
    *,
    job: Any,
    project_slug: str,
    engine: str,
    default_queue: str | None,
    default_timezone: str = "UTC",
    scheduled_time: datetime | None = None,
    scheduled_time_is_utc: bool = False,
) -> ImportedSchedule:
    """Convert one ``rq.job.Job`` into an :class:`ImportedSchedule`.

    rq-scheduler stuffs schedule metadata into the job's ``meta``
    dict at enqueue time:

    - ``cron_string`` - cron expression for cron jobs
    - ``interval`` - seconds between runs for interval jobs

    A job with neither ``cron_string`` nor ``interval`` is a
    one-shot ``enqueue_at`` job; we use the original schedule time
    as the clocked expression.
    """
    meta = getattr(job, "meta", None) or {}
    func_name = job.func_name  # "module.func" form used by rq

    cron_string = meta.get("cron_string")
    interval = meta.get("interval")

    args = list(job.args or ())
    kwargs = dict(job.kwargs or {})

    queue = getattr(job, "origin", None) or default_queue

    if cron_string:
        timezone = default_timezone if meta.get("use_local_timezone") else "UTC"
        return ImportedSchedule(
            project_slug=project_slug,
            name=str(job.id),
            engine=engine,
            kind="cron",
            expression=str(cron_string),
            timezone=timezone,
            task_name=str(func_name),
            queue=queue,
            args=args,
            kwargs=kwargs,
            catch_up="skip",
            is_enabled=True,
            source="imported_rq",
        )

    if interval:
        return ImportedSchedule(
            project_slug=project_slug,
            name=str(job.id),
            engine=engine,
            kind="interval",
            expression=f"{int(interval)}s",
            timezone=default_timezone,
            task_name=str(func_name),
            queue=queue,
            args=args,
            kwargs=kwargs,
            catch_up="skip",
            is_enabled=True,
            source="imported_rq",
        )

    # One-shot enqueue_at: the scheduled_at attribute is a datetime.
    schedule_at = scheduled_time or getattr(job, "scheduled_at", None) or meta.get("scheduled_at")
    if schedule_at is None:
        raise _UnsupportedJobError(
            "no cron_string, interval, or scheduled_at - job is not a "
            "recognised rq-scheduler shape",
        )
    if isinstance(schedule_at, datetime):
        if schedule_at.tzinfo is None:
            if not scheduled_time_is_utc:
                raise _UnsupportedJobError(
                    "one-shot time is timezone-naive and its source timezone "
                    "is unknown; refusing to shift the execution instant"
                )
            # rq-scheduler's get_jobs(with_times=True) converts the Redis epoch
            # score with datetime.utcfromtimestamp, which is naive but UTC.
            schedule_at = schedule_at.replace(tzinfo=UTC)
        expression = schedule_at.isoformat()
    else:
        expression = str(schedule_at)
    return ImportedSchedule(
        project_slug=project_slug,
        name=str(job.id),
        engine=engine,
        kind="clocked",
        expression=expression,
        timezone=default_timezone,
        task_name=str(func_name),
        queue=queue,
        args=args,
        kwargs=kwargs,
        catch_up="skip",
        is_enabled=True,
        source="imported_rq",
    )


def _validate_timezone(value: str) -> None:
    try:
        ZoneInfo(value)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError(f"unknown timezone {value!r}") from exc


__all__ = ["read_rq_scheduler"]
