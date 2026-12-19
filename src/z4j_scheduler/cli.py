"""Typer CLI entry point.

Subcommands (per ``docs/historical/SCHEDULER-DESIGN-DRAFT-2026-04.md §15.4``):

    z4j-scheduler serve                   Run the scheduler process
    z4j-scheduler version                 Print the installed version
    z4j-scheduler info                    Print resolved settings + status
    z4j-scheduler schedules add ...       Create a schedule (one-off)
    z4j-scheduler schedules list ...      List schedules
    z4j-scheduler schedules trigger ...   Manual trigger
    z4j-scheduler schedules disable ...   Disable a schedule
    z4j-scheduler import --from <tool>    Migrate from celery-beat / rq / aps / cron / huey / arq / taskiq
    z4j-scheduler export --to <tool>      Reverse migration

``serve``, ``version``, ``info``, and the ``schedules`` +
``import``/``export`` families work end to end. Any remaining stub emits
a clear "not yet implemented" message instead of a missing-command error.
"""

from __future__ import annotations

import asyncio
import re
import sys
import tempfile
from typing import TYPE_CHECKING, Any

import typer

from z4j_scheduler.version import __version__

if TYPE_CHECKING:  # pragma: no cover
    from collections.abc import Callable, Iterable

    from z4j_scheduler.exporters._client import ExportedSchedule
    from z4j_scheduler.importers._core import ImportedSchedule

# ---------------------------------------------------------------------------
# Secrets on the command line
#
# A value given on argv is visible to other local users through the process
# list and is kept in shell history. Every secret-bearing option therefore
# also reads from an environment variable and from a file option; a value
# that does come from argv still works and prints a one-line warning.
# ---------------------------------------------------------------------------

_API_TOKEN_ENV = "Z4J_SCHEDULER_BRAIN_API_TOKEN"  # noqa: S105  a variable name, not a secret
_PASSWORD_KEYS = frozenset({"password", "passwd", "pass", "pwd", "sslpassword", "ssl_password"})


def _came_from_argv(ctx: typer.Context, param: typer.CallbackParam) -> bool:
    if param.name is None:
        return False
    source = ctx.get_parameter_source(param.name)
    # Compared by name: recent Typer releases carry their own copy of Click,
    # whose ParameterSource is a different enum from an installed Click's.
    return getattr(source, "name", None) == "COMMANDLINE"


def _argv_secret_warning(param: typer.CallbackParam) -> None:
    flag = param.opts[0] if param.opts else str(param.name)
    envvar = param.envvar if isinstance(param.envvar, str) else None
    instead = f"{envvar} or {flag}-file" if envvar else f"{flag}-file"
    typer.echo(
        f"warning: {flag} on the command line is visible to other local users "
        f"and kept in shell history; use {instead} instead",
        err=True,
    )


def _warn_secret_on_argv(
    ctx: typer.Context, param: typer.CallbackParam, value: str | None
) -> str | None:
    """Option callback: warn when a secret value was typed on the command line."""
    if value and _came_from_argv(ctx, param):
        _argv_secret_warning(param)
    return value


def _url_has_password(value: str) -> bool:
    """True when a URL or libpq DSN carries a password.

    Looks at the URL's userinfo, its decoded query keys, and the keywords of
    a ``key=value`` DSN, so a path that merely contains the word does not
    count and a percent-encoded key does.
    """
    from urllib.parse import parse_qsl, unquote, urlsplit

    keys: set[str] = set()
    try:
        parts = urlsplit(value)
        if parts.password:
            return True
        keys.update(
            k.strip().lower() for k, v in parse_qsl(parts.query, keep_blank_values=True) if v
        )
    except ValueError:
        pass
    if "://" in value:
        return bool(keys & _PASSWORD_KEYS)
    # A libpq keyword DSN. libpq allows spaces around the "=" of a keyword;
    # an empty value carries no password.
    for token in re.sub(r"\s*=\s*", "=", value).split():
        key, sep, val = token.partition("=")
        if sep and val.strip("'\""):
            keys.add(unquote(key).strip().lower())
    return bool(keys & _PASSWORD_KEYS)


def _warn_url_password_on_argv(
    ctx: typer.Context, param: typer.CallbackParam, value: str | None
) -> str | None:
    """Option callback: warn when a URL or DSN typed on the command line holds a password."""
    if value and _came_from_argv(ctx, param) and _url_has_password(value):
        _argv_secret_warning(param)
    return value


def _secret(value: str | None, path: str | None, flag: str) -> str | None:
    """The secret from ``path`` when that file option is given, else ``value``.

    The file's whole content is the value, surrounding whitespace removed.
    Error messages name the file, never its content.
    """
    if path is None:
        return value
    from pathlib import Path

    try:
        text = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        reason = getattr(exc, "strerror", None) or type(exc).__name__
        raise typer.BadParameter(f"cannot read {path!r}: {reason}", param_hint=flag) from None
    secret = text.strip()
    if not secret:
        raise typer.BadParameter(f"{path!r} is empty", param_hint=flag)
    return secret


def _token(value: str | None, path: str | None, flag: str) -> str | None:
    """A bearer token from its option, environment variable or file.

    A token goes into an HTTP header. A value the header cannot carry (a
    line break or other control character, a space or tab at either end, a
    character outside ASCII) makes the HTTP library raise an error that can
    quote the whole header, token included. So exactly those values are
    refused here, with a message that names only the option; a space or tab
    inside the token is carried as before.
    """
    token = _secret(value, path, flag)
    if token is not None and not _header_can_carry(token):
        raise typer.BadParameter(
            "the token holds a line break, a control character, a non-ASCII "
            "character or a space at either end; it must be one line of ASCII text",
            param_hint=flag.removesuffix("-file"),
        )
    return token


def _header_can_carry(token: str) -> bool:
    return (
        token.isascii()
        and token == token.strip(" \t")
        and not any((ord(ch) < 32 and ch != "\t") or ord(ch) == 127 for ch in token)
    )


def _api_token_option() -> Any:
    return typer.Option(
        None,
        "--api-token",
        envvar=_API_TOKEN_ENV,
        callback=_warn_secret_on_argv,
        help=(
            f"bearer token for brain (env {_API_TOKEN_ENV}, or --api-token-file); "
            "on the command line it is visible to other local users"
        ),
    )


def _api_token_file_option() -> Any:
    return typer.Option(
        None,
        "--api-token-file",
        help="read the bearer token for brain from this file (wins over --api-token)",
    )


app = typer.Typer(
    name="z4j-scheduler",
    help=(
        "z4j-scheduler - the modern Python scheduler in the z4j "
        "stack. Engine-agnostic, dynamic-CRUD, HA-ready."
    ),
    no_args_is_help=True,
    add_completion=False,
    # A crash must not print a command's locals: they hold the API token,
    # bearer token or DSN the command was given.
    pretty_exceptions_show_locals=False,
)


@app.command()
def serve() -> None:
    """Run the scheduler process.

    Reads configuration from ``Z4J_SCHEDULER_*`` environment variables
    (see ``docs/historical/SCHEDULER-DESIGN-DRAFT-2026-04.md §20`` for the full reference). Connects
    to brain via the gRPC URL, populates the schedule cache from the
    initial sync, then ticks until SIGTERM.

    The process exits 0 on graceful shutdown, 1 on startup failure
    (bad config, brain unreachable, mTLS rejection, etc.).
    """
    # Settings are imported here (not at module top) so the CLI's
    # other subcommands (version, --help) work even when the env
    # vars are not set. Settings instantiation enforces the
    # required-field validation at this point only.
    from z4j_scheduler.main import run_from_settings
    from z4j_scheduler.settings import Settings

    try:
        settings = Settings()  # type: ignore[call-arg]
    except Exception as exc:
        # Pydantic's default ValidationError repr dumps the full
        # input dict including any unrelated env vars Pydantic saw
        # (e.g. from a co-located .env file). Extract just the
        # missing/invalid field names so secret-shaped values from
        # other components do not bleed into our stderr.
        from pydantic import ValidationError

        if isinstance(exc, ValidationError):
            typer.echo(
                "configuration error - the following Z4J_SCHEDULER_* "
                "environment variables are missing or invalid:",
                err=True,
            )
            for err in exc.errors():
                loc = ".".join(str(p) for p in err["loc"])
                typer.echo(f"  - {loc}: {err['msg']}", err=True)
            typer.echo(
                "\nSee docs/historical/SCHEDULER-DESIGN-DRAFT-2026-04.md §20 for the env-var reference.",
                err=True,
            )
        else:
            typer.echo(f"configuration error: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    # uvloop is configured here so it applies to the entire scheduler
    # event loop, not just asyncio.run's default. Linux/macOS only;
    # the conditional dep + import-error guard handle Windows.
    try:
        import uvloop

        uvloop.install()
    except ImportError:
        # Default asyncio loop is fine - just slower under load. Not
        # a fatal problem for a local-dev or Windows install.
        pass

    exit_code = asyncio.run(run_from_settings(settings))
    raise typer.Exit(code=exit_code)


@app.command()
def version() -> None:
    """Print the installed package version."""
    typer.echo(__version__)


@app.command()
def check(
    brain_grpc_url: str = typer.Option(
        None,
        "--brain-grpc-url",
        envvar="Z4J_SCHEDULER_BRAIN_GRPC_URL",
        help="brain gRPC URL to probe",
    ),
    brain_rest_url: str = typer.Option(
        None,
        "--brain-rest-url",
        envvar="Z4J_SCHEDULER_BRAIN_REST_URL",
        help="brain REST URL for /health probe",
    ),
) -> None:
    """Compact pass/fail health check.

    Same brain-reachability probes as ``doctor`` but emits one
    line per failed check (or a single OK line) - suitable for
    cron jobs, deploy gates, and Nagios-style monitors. Exit 0 =
    healthy, exit 1 = at least one check failed.
    """
    import socket
    from urllib.parse import urlparse
    from urllib.request import urlopen

    fails: list[str] = []

    if not brain_grpc_url:
        fails.append("Z4J_SCHEDULER_BRAIN_GRPC_URL: not set")
    else:
        try:
            parsed = urlparse(
                brain_grpc_url if "://" in brain_grpc_url else f"//{brain_grpc_url}",
            )
            host, port = parsed.hostname, parsed.port or 443
            if not host:
                fails.append(f"grpc URL: malformed ({brain_grpc_url})")
            else:
                with socket.create_connection((host, port), timeout=3.0):
                    pass
        except OSError as exc:
            fails.append(f"grpc TCP: {exc}")

    if brain_rest_url:
        try:
            with urlopen(  # noqa: S310
                brain_rest_url.rstrip("/") + "/health",
                timeout=3.0,
            ) as resp:
                if resp.status >= 400:
                    fails.append(f"rest /health: HTTP {resp.status}")
        except OSError as exc:
            fails.append(f"rest /health: {exc}")

    if fails:
        for f in fails:
            typer.echo(f"z4j-scheduler check: {f}", err=True)
        raise typer.Exit(code=1)
    typer.echo("z4j-scheduler check: all green")


@app.command()
def status() -> None:
    """One-line introspection.

    Reports the installed z4j-scheduler version, configured brain
    URLs (from env), and process supervisor hint. Doesn't probe
    the brain - use ``check`` for that. Useful for "what version
    is on this host?" type questions during incident triage.
    """
    import os as _os

    typer.echo("z4j-scheduler status:")
    typer.echo(f"  version:           {__version__}")
    typer.echo(
        f"  brain_grpc_url:    {_os.environ.get('Z4J_SCHEDULER_BRAIN_GRPC_URL', '<unset>')}",
    )
    typer.echo(
        f"  brain_rest_url:    {_os.environ.get('Z4J_SCHEDULER_BRAIN_REST_URL', '<unset>')}",
    )
    typer.echo(
        f"  embedded mode:     {_os.environ.get('Z4J_EMBEDDED_SCHEDULER', '<unset>')}",
    )
    typer.echo(
        "  process control:   restart via your supervisor "
        "(systemctl restart z4j-scheduler, or restart the brain if "
        "running embedded with Z4J_EMBEDDED_SCHEDULER=true).",
    )


@app.command()
def restart() -> None:
    """Stub for symmetry.

    z4j-scheduler runs as a standalone process (or as a supervised
    subprocess of z4j-brain when ``Z4J_EMBEDDED_SCHEDULER=true``);
    in neither case does the scheduler manage its own connection
    pool the way framework agents do. Restart it via your process
    supervisor instead.

    This command exists for surface-area parity with other z4j
    packages (``z4j-django restart``, ``z4j-flask restart``, etc.)
    and prints the canonical command for each common deploy
    pattern. Exit code 1 because nothing was actually restarted.
    """
    typer.echo(
        "z4j-scheduler restart: not directly supported.\n"
        "\n"
        "  Restart via your process supervisor:\n"
        "    systemctl restart z4j-scheduler        # systemd\n"
        "    supervisorctl restart z4j-scheduler    # supervisord\n"
        "    docker restart <z4j-scheduler-container>\n"
        "\n"
        "  Or if running embedded (Z4J_EMBEDDED_SCHEDULER=true):\n"
        "    systemctl restart z4j                  # restart the brain\n"
        "    z4j-django restart                     # if launched by Django\n",
        err=True,
    )
    raise typer.Exit(code=1)


@app.command()
def info(
    url: str = typer.Option(
        "http://localhost:7800",
        "--url",
        envvar="Z4J_SCHEDULER_INFO_URL",
        help="the local scheduler's HTTP base URL (env Z4J_SCHEDULER_INFO_URL)",
    ),
    token: str | None = typer.Option(
        None,
        "--token",
        envvar="Z4J_SCHEDULER_METRICS_AUTH_TOKEN",
        callback=_warn_secret_on_argv,
        help=(
            "bearer token, if the scheduler gates /info (env "
            "Z4J_SCHEDULER_METRICS_AUTH_TOKEN, or --token-file); on the "
            "command line it is visible to other local users"
        ),
    ),
    token_file: str | None = typer.Option(
        None,
        "--token-file",
        help="read the /info bearer token from this file (wins over --token)",
    ),
    json_out: bool = typer.Option(
        False,
        "--json/--no-json",
        help="emit raw JSON instead of the table view",
    ),
) -> None:
    """Print the local scheduler instance's runtime status.

    Hits the running scheduler's ``GET /info`` (the same snapshot the
    brain's Schedulers fleet grid fans out): version, instance id,
    uptime, readiness, subsystem health, and schedules loaded. Exits 1
    with a clear message when the scheduler is not reachable, so shell
    scripts and health probes get a non-zero code rather than the old
    Phase-1 stub's exit 2.
    """
    import json

    import httpx

    token = _token(token, token_file, "--token-file")
    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        response = httpx.get(
            f"{url.rstrip('/')}/info",
            headers=headers,
            timeout=5.0,
        )
        response.raise_for_status()
    except httpx.ConnectError:
        typer.echo(
            f"scheduler not reachable at {url} - is `z4j-scheduler serve` "
            "running and bound to this address?",
            err=True,
        )
        raise typer.Exit(code=1) from None
    except httpx.HTTPError as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        detail = f"HTTP {status}" if status else type(exc).__name__
        typer.echo(f"GET {url}/info failed: {detail}", err=True)
        raise typer.Exit(code=1) from None

    data = response.json()
    if json_out:
        typer.echo(json.dumps(data, indent=2))
        return

    subs = data.get("subsystems", {})
    typer.echo(f"version           {data.get('version', '?')}")
    typer.echo(f"instance_id       {data.get('instance_id', '?')}")
    typer.echo(f"started_at        {data.get('started_at', '?')}")
    typer.echo(f"uptime_seconds    {data.get('uptime_seconds', '?')}")
    typer.echo(f"ready             {data.get('ready', '?')}")
    typer.echo(f"schedules_loaded  {data.get('schedules_loaded', '?')}")
    typer.echo("subsystems:")
    for key in (
        "brain_client_connected",
        "cache_initial_sync_complete",
        "leader_gate_initialised",
    ):
        typer.echo(f"  {key:<30} {subs.get(key, '?')}")


@app.command()
def doctor(  # noqa: PLR0912, PLR0915  flat CLI diagnostics dispatch
    brain_grpc_url: str = typer.Option(
        None,
        "--brain-grpc-url",
        envvar="Z4J_SCHEDULER_BRAIN_GRPC_URL",
        help="brain gRPC URL to probe (env Z4J_SCHEDULER_BRAIN_GRPC_URL)",
    ),
    brain_rest_url: str = typer.Option(
        None,
        "--brain-rest-url",
        envvar="Z4J_SCHEDULER_BRAIN_REST_URL",
        help="brain REST URL for /health probe",
    ),
    tls_cert: str = typer.Option(
        None,
        "--tls-cert",
        envvar="Z4J_SCHEDULER_TLS_CERT",
        help="path to client cert PEM",
    ),
    tls_key: str = typer.Option(
        None,
        "--tls-key",
        envvar="Z4J_SCHEDULER_TLS_KEY",
        help="path to client key PEM",
    ),
    tls_ca: str = typer.Option(
        None,
        "--tls-ca",
        envvar="Z4J_SCHEDULER_TLS_CA",
        help="path to CA bundle PEM",
    ),
    leader_pg_dsn: str = typer.Option(
        None,
        "--leader-pg-dsn",
        envvar="Z4J_SCHEDULER_LEADER_PG_DSN",
        callback=_warn_url_password_on_argv,
        help=(
            "Postgres DSN for HA leader gate (optional - skipped if unset; env "
            "Z4J_SCHEDULER_LEADER_PG_DSN, or --leader-pg-dsn-file when it "
            "holds a password)"
        ),
    ),
    leader_pg_dsn_file: str | None = typer.Option(
        None,
        "--leader-pg-dsn-file",
        help="read the leader-gate Postgres DSN from this file (wins over --leader-pg-dsn)",
    ),
) -> None:
    """Diagnose common config + connectivity errors before ``serve``.

    Runs through the failure modes operators hit when first wiring
    z4j-scheduler against a brain:

    - Required env vars are set + parseable.
    - The mTLS PEM files exist + are readable + parseable + match.
      Catches the "wrong cert / key pair" case and the "CA doesn't
      sign this cert" case.
    - Brain REST /health responds.
    - Brain gRPC SchedulerService Ping responds.
    - (If supplied) Postgres DSN connects + we can take + release a
      throwaway advisory lock.

    Returns exit code 0 if every check passes, 1 if any check fails.
    Each check prints PASS / FAIL / SKIP + a one-line reason. The
    intent is the operator's first command after `pip install` -
    surfaces the actual problem instead of a cryptic stack trace
    from `serve` failing to bind.
    """
    leader_pg_dsn = _secret(leader_pg_dsn, leader_pg_dsn_file, "--leader-pg-dsn-file") or ""
    import socket
    import ssl
    from pathlib import Path
    from urllib.request import urlopen

    failed = False

    def _print(label: str, status: str, detail: str = "") -> None:
        nonlocal failed
        if status == "FAIL":
            failed = True
        # ASCII markers - the doctor command runs on Windows shells
        # whose default cp1252 codepage can't render checkmarks. Stay
        # portable; operators reading the output can pattern-match
        # PASS / FAIL / SKIP just as easily.
        marker = {"PASS": "ok ", "FAIL": "FAIL", "SKIP": "-- "}.get(status, "?")
        typer.echo(f"  [{marker}] {status:<5} {label}{f': {detail}' if detail else ''}")

    typer.echo("z4j-scheduler doctor")
    typer.echo("=" * 50)

    # 1. Env vars
    typer.echo("\nConfig:")
    if brain_grpc_url:
        _print("Z4J_SCHEDULER_BRAIN_GRPC_URL", "PASS", brain_grpc_url)
    else:
        _print(
            "Z4J_SCHEDULER_BRAIN_GRPC_URL",
            "FAIL",
            "unset; required by serve",
        )
    if brain_rest_url:
        _print("Z4J_SCHEDULER_BRAIN_REST_URL", "PASS", brain_rest_url)
    else:
        _print(
            "Z4J_SCHEDULER_BRAIN_REST_URL",
            "FAIL",
            "unset; required by serve",
        )

    # 2. TLS material
    typer.echo("\nmTLS material:")
    cert_paths = {"cert": tls_cert, "key": tls_key, "ca": tls_ca}
    pem_data: dict[str, bytes] = {}
    for label, path_str in cert_paths.items():
        if not path_str:
            _print(f"TLS_{label.upper()}", "FAIL", "unset")
            continue
        path = Path(path_str)
        if not path.is_file():
            _print(f"TLS_{label.upper()}", "FAIL", f"file not found: {path}")
            continue
        try:
            data = path.read_bytes()
        except OSError as exc:
            _print(f"TLS_{label.upper()}", "FAIL", f"unreadable: {exc}")
            continue
        if not data.strip():
            _print(f"TLS_{label.upper()}", "FAIL", "empty file")
            continue
        pem_data[label] = data
        _print(f"TLS_{label.upper()}", "PASS", f"{len(data)} bytes")

    # 3. Cert + key pairing
    if "cert" in pem_data and "key" in pem_data:
        try:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            with (
                tempfile.NamedTemporaryFile(
                    suffix=".crt",
                    delete=False,
                ) as cf,
                tempfile.NamedTemporaryFile(
                    suffix=".key",
                    delete=False,
                ) as kf,
            ):
                cf.write(pem_data["cert"])
                kf.write(pem_data["key"])
                cf.flush()
                kf.flush()
                cf_name, kf_name = cf.name, kf.name
            try:
                ctx.load_cert_chain(certfile=cf_name, keyfile=kf_name)
                _print(
                    "cert + key pair",
                    "PASS",
                    "match (same modulus)",
                )
            finally:
                Path(cf_name).unlink(missing_ok=True)
                Path(kf_name).unlink(missing_ok=True)
        except (ssl.SSLError, OSError) as exc:
            _print(
                "cert + key pair",
                "FAIL",
                f"mismatch or unparseable: {exc}",
            )

    # 4. CA chain validation
    if "cert" in pem_data and "ca" in pem_data:
        try:
            from cryptography import x509 as _x509

            cert_obj = _x509.load_pem_x509_certificate(pem_data["cert"])
            ca_obj = _x509.load_pem_x509_certificate(pem_data["ca"])
            # Verify the cert's issuer subject matches the CA's
            # subject (the simple version of "is this signed by
            # that CA?"). Full chain verification would require an
            # SSL handshake, which the gRPC ping below does anyway.
            if cert_obj.issuer == ca_obj.subject:
                _print("CA issued cert", "PASS", "issuer matches CA subject")
            else:
                _print(
                    "CA issued cert",
                    "FAIL",
                    "issuer != CA subject (cert was signed by a different CA)",
                )
        except Exception as exc:
            _print("CA issued cert", "FAIL", f"parse error: {exc}")

    # 5. Brain REST /health probe
    typer.echo("\nBrain reachability:")
    if brain_rest_url:
        rest_url = brain_rest_url.rstrip("/") + "/api/v1/health"
        try:
            with urlopen(rest_url, timeout=5) as resp:  # noqa: S310
                if resp.status == 200:
                    _print("brain REST /health", "PASS", f"{rest_url} -> 200")
                else:
                    _print(
                        "brain REST /health",
                        "FAIL",
                        f"{rest_url} -> {resp.status}",
                    )
        except Exception as exc:
            _print("brain REST /health", "FAIL", f"{rest_url} -> {exc}")

    # 6. Brain gRPC reachability (TCP probe; full mTLS Ping requires
    # an event loop + grpcio import that we keep light here)
    if brain_grpc_url:
        host_port = brain_grpc_url.rsplit("//", maxsplit=1)[-1]
        host, _, port_s = host_port.partition(":")
        try:
            port = int(port_s)
        except ValueError:
            _print(
                "brain gRPC TCP",
                "FAIL",
                f"unparseable port in {brain_grpc_url!r}",
            )
        else:
            try:
                with socket.create_connection((host, port), timeout=5):
                    _print(
                        "brain gRPC TCP",
                        "PASS",
                        f"{host}:{port} accepts",
                    )
            except OSError as exc:
                _print("brain gRPC TCP", "FAIL", f"{host}:{port} -> {exc}")

    # 7. Postgres advisory lock probe (optional)
    typer.echo("\nLeader gate (HA):")
    if not leader_pg_dsn:
        _print(
            "Postgres advisory lock",
            "SKIP",
            "Z4J_SCHEDULER_LEADER_PG_DSN unset (single-instance mode)",
        )
    else:
        try:
            import asyncpg

            async def _probe() -> tuple[bool, str]:
                try:
                    conn = await asyncpg.connect(leader_pg_dsn, timeout=5)
                except Exception as exc:
                    # The driver's text can quote parts of the DSN.
                    return False, f"connect failed: {type(exc).__name__}"
                try:
                    # Take + release a bench-only key. Doesn't conflict
                    # with the production scheduler's keys.
                    got = await conn.fetchval(
                        "SELECT pg_try_advisory_lock(0, 1)",
                    )
                    if not got:
                        return False, "another connection holds the bench key"
                    await conn.fetchval(
                        "SELECT pg_advisory_unlock(0, 1)",
                    )
                    return True, "acquire + release OK"
                finally:
                    await conn.close()

            ok, detail = asyncio.run(_probe())
            _print(
                "Postgres advisory lock",
                "PASS" if ok else "FAIL",
                detail,
            )
        except ImportError:
            _print(
                "Postgres advisory lock",
                "SKIP",
                "asyncpg not installed (pip install asyncpg)",
            )

    typer.echo("=" * 50)
    if failed:
        typer.echo("doctor: at least one check FAILED.", err=True)
        raise typer.Exit(code=1)
    typer.echo("doctor: all checks passed.")


# ---------------------------------------------------------------------------
# schedules CRUD subcommands (Phase 5 §15.4 bare-Python CLI)
# ---------------------------------------------------------------------------
#
# These wrap the brain REST endpoints so operators have a CLI for
# the same operations the dashboard offers. Useful for deploy hooks
# / one-shot adjustments / scripting. Every subcommand requires
# ``--brain-url`` + ``--api-token`` (env: ``Z4J_SCHEDULER_BRAIN_*``).

schedules_app = typer.Typer(
    help=(
        "Manage z4j-scheduler-owned schedules from the command line. "
        "Wraps brain's REST API; operates on the same project + table "
        "as the dashboard."
    ),
    no_args_is_help=True,
    pretty_exceptions_show_locals=False,
)
app.add_typer(schedules_app, name="schedules")


@schedules_app.command("add")
def schedules_add(
    project: str = typer.Option(..., "--project", help="brain project slug"),
    name: str = typer.Option(..., "--name", help="schedule name (unique per project)"),
    engine: str = typer.Option("celery", "--engine", help="engine adapter"),
    kind: str = typer.Option(
        ...,
        "--kind",
        help="schedule kind: 'cron' / 'interval' / 'clocked' / 'solar'",
    ),
    expression: str = typer.Option(
        ...,
        "--expression",
        help=(
            "kind-specific expression: 5-field crontab (cron), '<N>{s,m,h,d}' "
            "(interval), or ISO-8601 timestamp (clocked)"
        ),
    ),
    task_name: str = typer.Option(
        ...,
        "--task-name",
        help="fully-qualified task name to invoke",
    ),
    timezone: str = typer.Option("UTC", "--timezone"),
    queue: str | None = typer.Option(None, "--queue"),
    args_json: str | None = typer.Option(
        None,
        "--args",
        help="JSON list of positional task args",
    ),
    kwargs_json: str | None = typer.Option(
        None,
        "--kwargs",
        help="JSON object of task kwargs",
    ),
    catch_up: str = typer.Option("skip", "--catch-up"),
    enabled: bool = typer.Option(
        True,
        "--enabled/--disabled",
        help="seed the schedule in the enabled state (default) or disabled",
    ),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
) -> None:
    """Create one schedule via brain's POST /schedules endpoint.

    Mirrors the dashboard's "New Schedule" form. Returns the
    created row's brain id on stdout so deploy scripts can capture
    it.
    """
    api_token = _token(api_token, api_token_file, "--api-token-file")
    import json

    schedule_kinds = ("cron", "interval", "clocked", "solar")
    if kind not in schedule_kinds:
        typer.echo(
            f"--kind must be one of {schedule_kinds}; got {kind!r}",
            err=True,
        )
        raise typer.Exit(code=2)

    body = {
        "name": name,
        "engine": engine,
        "kind": kind,
        "expression": expression,
        "task_name": task_name,
        "timezone": timezone,
        "queue": queue,
        "args": json.loads(args_json) if args_json else [],
        "kwargs": json.loads(kwargs_json) if kwargs_json else {},
        "catch_up": catch_up,
        "is_enabled": enabled,
        "scheduler": "z4j-scheduler",
        "source": "cli",
    }
    response = _brain_post(
        brain_url=brain_url,
        api_token=api_token,
        path=f"/api/v1/projects/{project}/schedules",
        body=body,
        expect_status=(201,),
    )
    typer.echo(response["id"])


@schedules_app.command("list")
def schedules_list(
    project: str = typer.Option(..., "--project"),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
    json_output: bool = typer.Option(
        False,
        "--json/--no-json",
        help="emit raw JSON instead of the human-readable table",
    ),
) -> None:
    """List every schedule in the project. Defaults to a tabular view."""
    api_token = _token(api_token, api_token_file, "--api-token-file")
    rows = _brain_get(
        brain_url=brain_url,
        api_token=api_token,
        path=f"/api/v1/projects/{project}/schedules",
    )
    if json_output:
        import json as _json

        typer.echo(_json.dumps(rows, indent=2))
        return
    if not rows:
        typer.echo("(no schedules)")
        return
    # Compact table - operators eyeball this from a deploy hook log.
    typer.echo(
        f"{'name':<30} {'kind':<10} {'expression':<25} {'enabled':<8} {'scheduler':<18}",
    )
    for r in rows:
        typer.echo(
            f"{r['name'][:30]:<30} {r['kind']:<10} {r['expression'][:25]:<25} "
            f"{r['is_enabled']!s:<8} {r['scheduler'][:18]:<18}",
        )


@schedules_app.command("trigger")
def schedules_trigger(
    project: str = typer.Option(..., "--project"),
    name: str = typer.Option(
        ...,
        "--name",
        help="schedule name (CLI looks up the id by name to keep arg surface small)",
    ),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
) -> None:
    """Fire a schedule once, out-of-band. Same as the dashboard 'Trigger now' button."""
    api_token = _token(api_token, api_token_file, "--api-token-file")
    schedule_id = _resolve_schedule_id_by_name(
        brain_url=brain_url,
        api_token=api_token,
        project=project,
        name=name,
    )
    response = _brain_post(
        brain_url=brain_url,
        api_token=api_token,
        path=f"/api/v1/projects/{project}/schedules/{schedule_id}/trigger",
        body={},
        expect_status=(200, 201),
    )
    typer.echo(f"triggered {name} → schedule_id={schedule_id}")
    if "id" in response:
        typer.echo(f"  schedule_id={response.get('id')}")


@schedules_app.command("disable")
def schedules_disable(
    project: str = typer.Option(..., "--project"),
    name: str = typer.Option(..., "--name"),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
) -> None:
    """Disable a schedule (operator pause, no delete)."""
    api_token = _token(api_token, api_token_file, "--api-token-file")
    schedule_id = _resolve_schedule_id_by_name(
        brain_url=brain_url,
        api_token=api_token,
        project=project,
        name=name,
    )
    _brain_post(
        brain_url=brain_url,
        api_token=api_token,
        path=f"/api/v1/projects/{project}/schedules/{schedule_id}/disable",
        body={},
        expect_status=(200,),
    )
    typer.echo(f"disabled {name}")


@schedules_app.command("edit")
def schedules_edit(  # noqa: PLR0912  flat CLI option dispatch
    project: str = typer.Option(..., "--project"),
    name: str = typer.Option(
        ...,
        "--name",
        help="schedule name (identity); cannot be changed via this command",
    ),
    expression: str = typer.Option(
        None,
        "--expression",
        help="new cron / interval / clocked / solar expression",
    ),
    task_name: str = typer.Option(
        None,
        "--task-name",
        help="rename the task this schedule fires",
    ),
    timezone_: str = typer.Option(
        None,
        "--timezone",
        help="IANA timezone for cron schedules",
    ),
    queue: str = typer.Option(
        None,
        "--queue",
        help="route fires onto this queue (engine-dependent)",
    ),
    catch_up: str = typer.Option(
        None,
        "--catch-up",
        help="skip / fire_one_missed / fire_all_missed",
    ),
    args: str = typer.Option(
        None,
        "--args",
        help="JSON array of positional args (e.g. '[42, \"x\"]')",
    ),
    kwargs: str = typer.Option(
        None,
        "--kwargs",
        help="JSON object of keyword args (e.g. '{\"flag\": true}')",
    ),
    enable: bool = typer.Option(
        None,
        "--enable/--disable",
        help="flip is_enabled (omit to leave unchanged)",
    ),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
) -> None:
    """Edit a schedule via brain's PATCH /schedules/{id}.

    Only the flags the operator passes are sent in the PATCH body;
    omitted fields stay at their current brain values. Useful for
    targeted ops scripts that flip ONE field (rotate a queue, bump
    a catch-up policy) without re-stating the whole schedule.
    """
    api_token = _token(api_token, api_token_file, "--api-token-file")
    import json

    schedule_id = _resolve_schedule_id_by_name(
        brain_url=brain_url,
        api_token=api_token,
        project=project,
        name=name,
    )
    body: dict[str, Any] = {}
    if expression is not None:
        body["expression"] = expression
    if task_name is not None:
        body["task_name"] = task_name
    if timezone_ is not None:
        body["timezone"] = timezone_
    if queue is not None:
        body["queue"] = queue or None
    if catch_up is not None:
        body["catch_up"] = catch_up
    if enable is not None:
        body["is_enabled"] = enable
    if args is not None:
        try:
            body["args"] = json.loads(args)
        except json.JSONDecodeError as exc:
            typer.echo(f"--args is not valid JSON: {exc}", err=True)
            raise typer.Exit(code=2) from exc
        if not isinstance(body["args"], list):
            typer.echo("--args must be a JSON array", err=True)
            raise typer.Exit(code=2)
    if kwargs is not None:
        try:
            body["kwargs"] = json.loads(kwargs)
        except json.JSONDecodeError as exc:
            typer.echo(f"--kwargs is not valid JSON: {exc}", err=True)
            raise typer.Exit(code=2) from exc
        if not isinstance(body["kwargs"], dict):
            typer.echo("--kwargs must be a JSON object", err=True)
            raise typer.Exit(code=2)

    if not body:
        typer.echo(
            "edit: no fields to change. Pass at least one of "
            "--expression / --task-name / --timezone / --queue / "
            "--catch-up / --args / --kwargs / --enable / --disable.",
            err=True,
        )
        raise typer.Exit(code=2)

    _brain_patch(
        brain_url=brain_url,
        api_token=api_token,
        path=f"/api/v1/projects/{project}/schedules/{schedule_id}",
        body=body,
    )
    typer.echo(
        f"updated {name}: {sorted(body.keys())}",
    )


@schedules_app.command("history")
def schedules_history(
    project: str = typer.Option(..., "--project"),
    name: str = typer.Option(..., "--name"),
    limit: int = typer.Option(
        20,
        "--limit",
        help="number of recent fires to show (capped at 1000 server-side)",
    ),
    json_out: bool = typer.Option(
        False,
        "--json/--no-json",
        help="emit raw JSON instead of the table view",
    ),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
) -> None:
    """Show the most recent fire history for a schedule.

    Mirrors the dashboard's "Last 50 fires" panel for shell-only
    operator use. Status / latency / error_message per row, newest
    first. ``--json`` is for piping into ``jq`` etc.
    """
    api_token = _token(api_token, api_token_file, "--api-token-file")
    import json

    schedule_id = _resolve_schedule_id_by_name(
        brain_url=brain_url,
        api_token=api_token,
        project=project,
        name=name,
    )
    rows = _brain_get(
        brain_url=brain_url,
        api_token=api_token,
        path=(f"/api/v1/projects/{project}/schedules/{schedule_id}/fires?limit={limit}"),
    )
    if json_out:
        typer.echo(json.dumps(rows, indent=2))
        return
    if not rows:
        typer.echo(f"no fires recorded for {name}")
        return
    typer.echo(
        f"{'fired_at':<25} {'status':<14} {'latency':>10}  detail",
    )
    typer.echo("-" * 78)
    for r in rows:
        fired_at = r.get("fired_at", "")[:25]
        status = r.get("status", "")
        latency = r.get("latency_ms")
        latency_s = f"{latency}ms" if latency is not None else "-"
        detail = (
            r.get("error_message")
            or r.get("error_code")
            or (f"cmd:{r.get('command_id', '')[:8]}..." if r.get("command_id") else "-")
        )
        # Truncate detail to keep the line under 120 columns.
        if len(detail) > 50:
            detail = detail[:47] + "..."
        typer.echo(
            f"{fired_at:<25} {status:<14} {latency_s:>10}  {detail}",
        )


@schedules_app.command("enable")
def schedules_enable(
    project: str = typer.Option(..., "--project"),
    name: str = typer.Option(..., "--name"),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
) -> None:
    """Re-enable a disabled schedule."""
    api_token = _token(api_token, api_token_file, "--api-token-file")
    schedule_id = _resolve_schedule_id_by_name(
        brain_url=brain_url,
        api_token=api_token,
        project=project,
        name=name,
    )
    _brain_post(
        brain_url=brain_url,
        api_token=api_token,
        path=f"/api/v1/projects/{project}/schedules/{schedule_id}/enable",
        body={},
        expect_status=(200,),
    )
    typer.echo(f"enabled {name}")


def _resolve_schedule_id_by_name(
    *,
    brain_url: str,
    api_token: str | None,
    project: str,
    name: str,
) -> str:
    """Look up a schedule's UUID by its human name within a project."""
    rows = _brain_get(
        brain_url=brain_url,
        api_token=api_token,
        path=f"/api/v1/projects/{project}/schedules",
    )
    for r in rows:
        if r["name"] == name:
            schedule_id: str = r["id"]
            return schedule_id
    raise typer.BadParameter(
        f"no schedule named {name!r} in project {project!r}",
    )


def _brain_get(
    *,
    brain_url: str,
    api_token: str | None,
    path: str,
) -> list[dict[str, Any]]:
    """Synchronous httpx GET wrapper for the schedules CLI.

    The CLI is short-lived + sync-shaped (typer); using sync httpx
    here keeps the command implementation small. The async path is
    available via :class:`BrainImportClient` when needed.
    """
    import httpx

    headers = {}
    if api_token:
        headers["Authorization"] = f"Bearer {api_token}"
    try:
        response = httpx.get(
            f"{brain_url.rstrip('/')}{path}",
            headers=headers,
            timeout=30.0,
        )
        response.raise_for_status()
    except httpx.HTTPError as exc:
        raise typer.Exit(code=1) from typer.BadParameter(
            f"brain GET {path} failed: {exc}",
        )
    rows: list[dict[str, Any]] = response.json()
    return rows


def _brain_patch(
    *,
    brain_url: str,
    api_token: str | None,
    path: str,
    body: dict[str, Any],
) -> dict[str, Any]:
    """Sync httpx PATCH wrapper. Used by ``schedules edit``.

    Mirrors ``_brain_post`` but for PATCH; the brain's update
    endpoint returns 200 on success, never 204. Bad input
    surfaces as 422 - we propagate the body so the operator
    sees which field failed.
    """
    import httpx

    headers = {"Content-Type": "application/json"}
    if api_token:
        headers["Authorization"] = f"Bearer {api_token}"
    response = httpx.patch(
        f"{brain_url.rstrip('/')}{path}",
        json=body,
        headers=headers,
        timeout=30.0,
    )
    if response.status_code != 200:
        typer.echo(
            f"brain PATCH {path} returned {response.status_code}: {response.text}",
            err=True,
        )
        raise typer.Exit(code=1)
    return response.json() if response.content else {}


def _brain_post(
    *,
    brain_url: str,
    api_token: str | None,
    path: str,
    body: dict[str, Any],
    expect_status: tuple[int, ...],
) -> dict[str, Any]:
    """Sync httpx POST wrapper. Raises typer.Exit on unexpected status."""
    import httpx

    headers = {"Content-Type": "application/json"}
    if api_token:
        headers["Authorization"] = f"Bearer {api_token}"
    response = httpx.post(
        f"{brain_url.rstrip('/')}{path}",
        json=body,
        headers=headers,
        timeout=30.0,
    )
    if response.status_code not in expect_status:
        typer.echo(
            f"brain POST {path} returned {response.status_code}: {response.text}",
            err=True,
        )
        raise typer.Exit(code=1)
    if response.status_code == 204 or not response.content:
        return {}
    result: dict[str, Any] = response.json()
    return result


# ---------------------------------------------------------------------------
# import / export
# ---------------------------------------------------------------------------


@app.command(name="import")
def import_(
    source: str = typer.Option(
        ...,
        "--from",
        help=(
            "source format: celery | django-celery-beat | rq | apscheduler | "
            "cron | huey | arq | taskiq | dramatiq"
        ),
    ),
    project: str = typer.Option(
        ...,
        "--project",
        help="brain project slug to attribute imported schedules to",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run/--no-dry-run",
        help=(
            "print parsed schedules as JSONL instead of POSTing "
            "them to brain (default: false - imports are pushed)"
        ),
    ),
    verify: bool = typer.Option(
        False,
        "--verify/--no-verify",
        help=(
            "compare what would be imported against brain's current "
            "state and print a diff (insert/update/unchanged/delete). "
            "Implies --dry-run; nothing is written to brain. Useful "
            "for CI lint steps + pre-deploy review."
        ),
    ),
    duration: str | None = typer.Option(
        None,
        "--duration",
        help=(
            "reserved shadow-verification window like '24h' / '7d' / "
            "'30m'. The importer has no independent source-side firing "
            "oracle yet, so combining this option with --verify fails "
            "closed after the static diff instead of certifying a cutover"
        ),
    ),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
        help="brain REST URL (default http://localhost:7700)",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
    # ---- celery -----
    celery_app: str | None = typer.Option(
        None,
        "--celery-app",
        help="(--from celery) module:attr pointing at the Celery app",
    ),
    # ---- django-celery-beat -----
    django_settings: str | None = typer.Option(
        None,
        "--django-settings",
        help=(
            "(--from django-celery-beat) DJANGO_SETTINGS_MODULE "
            "value to bootstrap django before reading PeriodicTask"
        ),
    ),
    # ---- rq -----
    redis_url: str | None = typer.Option(
        None,
        "--redis-url",
        envvar="Z4J_SCHEDULER_IMPORT_REDIS_URL",
        callback=_warn_url_password_on_argv,
        help=(
            "(--from rq) redis URL for rq-scheduler (env "
            "Z4J_SCHEDULER_IMPORT_REDIS_URL, or --redis-url-file when it holds a password)"
        ),
    ),
    redis_url_file: str | None = typer.Option(
        None,
        "--redis-url-file",
        help="(--from rq) read the redis URL from this file (wins over --redis-url)",
    ),
    # ---- apscheduler -----
    jobstore_url: str | None = typer.Option(
        None,
        "--jobstore-url",
        envvar="Z4J_SCHEDULER_IMPORT_JOBSTORE_URL",
        callback=_warn_url_password_on_argv,
        help=(
            "(--from apscheduler) SQLAlchemy URL for the APScheduler jobstore (env "
            "Z4J_SCHEDULER_IMPORT_JOBSTORE_URL, or --jobstore-url-file when it "
            "holds a password)"
        ),
    ),
    jobstore_url_file: str | None = typer.Option(
        None,
        "--jobstore-url-file",
        help=(
            "(--from apscheduler) read the jobstore URL from this file (wins over --jobstore-url)"
        ),
    ),
    jobstore_alias: str = typer.Option(
        "default",
        "--jobstore-alias",
        help="(--from apscheduler) alias of the jobstore (default 'default')",
    ),
    trust_pickled_jobstore: bool = typer.Option(
        False,
        "--trust-pickled-jobstore",
        help=(
            "(--from apscheduler) read the job store although APScheduler keeps each "
            "job pickled, so reading it runs code stored in that table. Only for a "
            "table that only you can write; refused without this flag."
        ),
    ),
    # ---- cron -----
    crontab: str | None = typer.Option(
        None,
        "--crontab",
        help="(--from cron) path to a crontab file",
    ),
    task_prefix: str | None = typer.Option(
        None,
        "--task-prefix",
        help=(
            "(--from cron) fully-qualified task name that takes the "
            "command line as its first arg (e.g. "
            "'myapp.shell.exec_command')"
        ),
    ),
    has_user_column: bool = typer.Option(
        False,
        "--user-column/--no-user-column",
        help=(
            "(--from cron) set when parsing /etc/crontab, which has a "
            "user field between the schedule and the command"
        ),
    ),
    # ---- huey -----
    huey_app: str | None = typer.Option(
        None,
        "--huey-app",
        help="(--from huey) module:attr pointing at the Huey instance",
    ),
    # ---- arq -----
    arq_settings: str | None = typer.Option(
        None,
        "--arq-settings",
        help="(--from arq) module:ClassName pointing at the arq WorkerSettings class",
    ),
    # ---- taskiq -----
    taskiq_broker: str | None = typer.Option(
        None,
        "--taskiq-broker",
        help="(--from taskiq) module:attr pointing at the taskiq AsyncBroker",
    ),
    # ---- shared options -----
    queue: str | None = typer.Option(
        None,
        "--queue",
        help="default queue applied to schedules whose source has none",
    ),
    timezone: str = typer.Option(
        "UTC",
        "--timezone",
        help=(
            "timezone tag applied to schedules whose source has none "
            "(cron, rq, huey, arq, taskiq) - default UTC"
        ),
    ),
    engine: str | None = typer.Option(
        None,
        "--engine",
        help=(
            "engine name written to brain (default: matches "
            "source - celery for celery / cron, rq for rq, etc.)"
        ),
    ),
) -> None:
    """Import existing schedules from another scheduler into z4j.

    Reads from one of celery-beat / django-celery-beat / rq-scheduler
    / APScheduler / system crontab / Huey periodic tasks / arq cron
    jobs / taskiq schedule labels, normalises into z4j's schedule
    shape, and either prints the JSONL view (``--dry-run``) or POSTs
    to brain's import endpoint. ``--from dramatiq`` prints migration
    guidance and exits 2: Dramatiq has no native scheduler to read.
    """
    api_token = _token(api_token, api_token_file, "--api-token-file")
    redis_url = _secret(redis_url, redis_url_file, "--redis-url-file")
    jobstore_url = _secret(jobstore_url, jobstore_url_file, "--jobstore-url-file")
    refused: list[tuple[str, str]] = []
    schedules = _do_import(
        source=source,
        project=project,
        celery_app=celery_app,
        django_settings=django_settings,
        redis_url=redis_url,
        jobstore_url=jobstore_url,
        jobstore_alias=jobstore_alias,
        crontab=crontab,
        task_prefix=task_prefix,
        has_user_column=has_user_column,
        queue=queue,
        timezone=timezone,
        engine=engine,
        huey_app=huey_app,
        arq_settings=arq_settings,
        taskiq_broker=taskiq_broker,
        refused=refused,
        trust_pickled_jobstore=trust_pickled_jobstore,
    )
    _print_refused(source, refused, imported=len(schedules))

    from z4j_scheduler.importers._core import (
        BrainImportClient,
        render_jsonl,
    )

    # Verify mode: compare the source's view to brain's view and
    # print a per-schedule diff. Doesn't write to brain. Implies
    # dry-run semantics for safety.
    if verify:
        _print_verify_diff(
            schedules=schedules,
            brain_url=brain_url,
            api_token=api_token,
            project=project,
            refused_names={job_id for job_id, _ in refused},
            source_label=_SOURCE_LABELS.get(source.strip().lower()),
        )
        # Refused jobs decide the exit status before the unavailable
        # duration check, which exits 2 on its own.
        _exit_if_refused(refused)
        if duration:
            _print_shadow_comparison(
                schedules=schedules,
                duration=duration,
            )
        return
    if duration and not verify:
        # --duration without --verify is almost certainly an
        # operator mistake. Refuse loudly rather than silently
        # ignoring it. Same pattern as `git push --force` not
        # being something we silently swallow.
        typer.echo(
            "--duration requires --verify; duration verification is currently unavailable "
            "and the combined command fails closed.",
            err=True,
        )
        raise typer.Exit(code=2)

    if dry_run:
        typer.echo(render_jsonl(schedules))
        typer.echo(
            f"\n[dry-run] would push {len(schedules)} schedule(s) to "
            f"project {project!r} on {brain_url}",
            err=True,
        )
        _exit_if_refused(refused)
        return

    if not schedules:
        typer.echo("no schedules found - nothing to push", err=True)
        _exit_if_refused(refused)
        return

    client = BrainImportClient(brain_url=brain_url, api_token=api_token)
    try:
        summary = asyncio.run(
            client.upload(project_slug=project, schedules=schedules),
        )
    except RuntimeError as exc:
        typer.echo(f"import failed: {exc}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        f"pushed {len(schedules)} schedule(s) to project {project!r} on {brain_url}:",
    )
    typer.echo(
        f"  inserted={summary.get('inserted', 0)}  "
        f"updated={summary.get('updated', 0)}  "
        f"unchanged={summary.get('unchanged', 0)}  "
        f"failed={summary.get('failed', 0)}",
    )
    errors = summary.get("errors") or {}
    if errors:
        typer.echo("\nper-row errors:", err=True)
        for idx, msg in errors.items():
            typer.echo(f"  [{idx}] {msg}", err=True)
        raise typer.Exit(code=1)
    _exit_if_refused(refused)


def _print_refused(source: str, refused: list[tuple[str, str]], *, imported: int) -> None:
    """Name every source job that was not imported, then the count."""
    if not refused:
        return
    for job_id, reason in refused:
        typer.echo(f"refused {job_id!r}: {reason}", err=True)
    typer.echo(
        f"refused {len(refused)} of {len(refused) + imported} {source} job(s); "
        "they were not imported",
        err=True,
    )


def _exit_if_refused(refused: list[tuple[str, str]]) -> None:
    """Exit 1 when any source job was refused, so nothing goes unnoticed."""
    if refused:
        raise typer.Exit(code=1)


@app.command(name="export")
def export(
    target: str = typer.Option(
        ...,
        "--to",
        help=(
            "reverse-export target: celery | rq | apscheduler | cron | "
            "huey | arq | taskiq | dramatiq"
        ),
    ),
    project: str = typer.Option(
        ...,
        "--project",
        help="brain project slug to read schedules from",
    ),
    out: str = typer.Option(
        "-",
        "--out",
        help=(
            "output path; '-' (default) writes to stdout. The export "
            "writes a single source-flavoured file the operator can "
            "review and apply manually"
        ),
    ),
    brain_url: str = typer.Option(
        "http://localhost:7700",
        "--brain-url",
        help="brain REST URL (default http://localhost:7700)",
    ),
    api_token: str | None = _api_token_option(),
    api_token_file: str | None = _api_token_file_option(),
    source_filter: str | None = typer.Option(
        None,
        "--source",
        help=(
            "only export schedules with this 'source' label "
            "(e.g. 'declarative_django'). Default: all sources."
        ),
    ),
    scheduler_filter: str = typer.Option(
        "z4j-scheduler",
        "--scheduler",
        help=(
            "only export schedules whose 'scheduler' field matches "
            "(default: 'z4j-scheduler'). Pass empty string to drop the filter."
        ),
    ),
) -> None:
    """Reverse-export z4j schedules back to another scheduler's format.

    Lets operators back out to celery-beat / rq / APScheduler / cron /
    Huey / arq / taskiq if they decide z4j-scheduler is not the right
    fit (``--to dramatiq`` renders guidance only, since Dramatiq has
    no native scheduler config). The export is
    *advisory*: we generate the source-shaped file, the operator
    reviews and applies it. We deliberately do NOT auto-write into
    the operator's deployment artefacts - you copy the printed
    output into your config and commit it.
    """
    api_token = _token(api_token, api_token_file, "--api-token-file")
    from z4j_scheduler.exporters._client import (
        fetch_schedules,
    )

    target = target.lower()
    renderer = _select_renderer(target)

    import httpx

    try:
        schedules = asyncio.run(
            fetch_schedules(
                brain_url=brain_url,
                project_slug=project,
                api_token=api_token,
                scheduler_filter=scheduler_filter or None,
                source_filter=source_filter,
            ),
        )
    except httpx.TransportError as exc:
        # Connection refused, DNS, TLS, timeout: the brain is not there to
        # ask. This used to be an httpx traceback with the brain down.
        typer.echo(
            f"export: brain not reachable at {brain_url} ({type(exc).__name__}) - "
            "is `z4j serve` running and bound to this address?",
            err=True,
        )
        raise typer.Exit(code=2) from None
    except httpx.HTTPStatusError as exc:
        typer.echo(
            f"export: brain answered {exc.response.status_code} for project {project!r}",
            err=True,
        )
        raise typer.Exit(code=2) from None
    except RuntimeError as exc:
        # fetch_schedules' own refusal (404: wrong slug or token lacks access).
        typer.echo(f"export: {exc}", err=True)
        raise typer.Exit(code=2) from None
    rendered = renderer(schedules)

    if out == "-":
        typer.echo(rendered)
    else:
        from pathlib import Path

        Path(out).write_text(rendered, encoding="utf-8")
        typer.echo(
            f"wrote {len(schedules)} schedule(s) to {out}",
            err=True,
        )


def _fetch_brain_schedules(httpx: Any, url: str, headers: dict[str, str]) -> list[dict[str, Any]]:
    """Every schedule row the brain lists, following its pages.

    The brain answers with ``{"items": [...], "next_cursor": ...}``; a brain
    from before pagination answered with a bare list, which is read whole.
    """
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    seen: set[str] = set()
    try:
        while True:
            params: dict[str, Any] = {"limit": 500}
            if cursor:
                params["cursor"] = cursor
            response = httpx.get(url, headers=headers, params=params, timeout=30.0)
            response.raise_for_status()
            body = response.json()
            if isinstance(body, list):
                rows.extend(body)
                return rows
            rows.extend(body.get("items") or [])
            cursor = body.get("next_cursor")
            if not cursor or cursor in seen:
                return rows
            seen.add(cursor)
    except httpx.HTTPError as exc:
        typer.echo(f"verify: brain unreachable: {type(exc).__name__}", err=True)
        raise typer.Exit(code=1) from None


# Source labels for importers that refuse jobs one at a time, so verify can
# find the brain's rows for that source even when every job was refused.
_SOURCE_LABELS = {"rq": "imported_rq"}


def _print_verify_diff(
    *,
    schedules: list[ImportedSchedule],
    brain_url: str,
    api_token: str | None,
    project: str,
    refused_names: set[str] | frozenset[str] = frozenset(),
    source_label: str | None = None,
) -> None:
    """Show per-schedule diff between the parsed source + brain.

    Pulls the project's current schedules from brain, joins them
    against what the importer would push, and prints a per-row
    classification: ``INSERT`` / ``UPDATE`` / ``UNCHANGED`` /
    ``DELETE`` (the last one fires when brain has rows for the
    same source label that the source no longer has - simulates
    what ``mode=replace_for_source`` would do).

    Useful for CI lint steps: if a deploy hook will run
    ``z4j-scheduler import``, run ``--verify`` first in CI to
    surface the change set in the PR review.

    Static comparison only - we don't actually parallel-run the
    source scheduler + z4j-scheduler. The spec's "parallel-run
    divergence" mode is deferred (would need to observe the
    source's actual fires, which requires a running source
    scheduler + result hooks - significant scope). Static verify
    catches the bulk of operator concerns: "did my cron string
    survive the round-trip? did the timezone? did the args /
    kwargs / queue come through?"
    """
    import httpx

    # Fetch brain's current view.
    headers = {}
    if api_token:
        headers["Authorization"] = f"Bearer {api_token}"
    brain_rows = _fetch_brain_schedules(
        httpx,
        f"{brain_url.rstrip('/')}/api/v1/projects/{project}/schedules",
        headers,
    )

    # Restrict to rows from the same source label - matches the
    # `replace_for_source` semantics the live import would use.
    # The source label comes from the rows, or from the caller when every
    # job was refused and there are no rows to read it from.
    if schedules:
        source_label = schedules[0].source
    brain_for_source = [r for r in brain_rows if r.get("source") == source_label]
    brain_by_name = {r["name"]: r for r in brain_for_source}

    will_insert: list[str] = []
    will_update: list[str] = []
    will_unchanged: list[str] = []
    for sched in schedules:
        existing = brain_by_name.get(sched.name)
        if existing is None:
            will_insert.append(sched.name)
        elif existing.get("source_hash") == sched.compute_hash():
            will_unchanged.append(sched.name)
        else:
            will_update.append(sched.name)

    declared_names = {s.name for s in schedules}
    # A refused job is neither declared nor deleted: the import leaves the
    # brain's row for it as it is.
    will_keep = [r["name"] for r in brain_for_source if r["name"] in refused_names]
    will_delete = [
        r["name"]
        for r in brain_for_source
        if r["name"] not in declared_names and r["name"] not in refused_names
    ]

    typer.echo(
        f"[verify] source={source_label!r} project={project!r}",
    )
    typer.echo(
        f"  insert={len(will_insert)} "
        f"update={len(will_update)} "
        f"unchanged={len(will_unchanged)} "
        f"delete={len(will_delete)}",
    )
    for label, names in (
        ("INSERT", will_insert),
        ("UPDATE", will_update),
        ("DELETE", will_delete),
        ("KEPT (refused, not imported)", will_keep),
    ):
        for name in names:
            typer.echo(f"  {label}: {name}")


def _print_shadow_comparison(
    *,
    schedules: list[ImportedSchedule],
    duration: str,
) -> None:
    """Refuse the not-yet-implemented two-sided cutover comparison.

    The importer returns only its normalized :class:`ImportedSchedule`
    values.  It does not retain an independent source-side firing oracle.
    Comparing predictions derived from those values to themselves can never
    detect an importer translation error, yet the report renderer labels an
    equal comparison ``Safe to flip``.  Fail closed until each importer can
    supply a genuinely independent source prediction.
    """
    del schedules, duration
    typer.echo(
        "--duration verification is unavailable: z4j-scheduler does not yet "
        "have an independent source-side firing oracle. The static --verify "
        "diff still ran, but it is not proof that a scheduler cutover is safe.",
        err=True,
    )
    raise typer.Exit(code=2)


def _select_renderer(  # noqa: PLR0911  one literal branch per --to value; tests/release reads them
    target: str,
) -> Callable[[Iterable[ExportedSchedule]], str]:
    """Resolve --to value to a renderer callable. Lazy imports keep
    extras only loaded for the path the user picked."""
    if target == "celery":
        from z4j_scheduler.exporters import celery as _celery

        return _celery.render
    if target == "rq":
        from z4j_scheduler.exporters import rq as _rq

        return _rq.render
    if target == "apscheduler":
        from z4j_scheduler.exporters import apscheduler as _aps

        return _aps.render
    if target == "cron":
        from z4j_scheduler.exporters import cron as _cron

        return _cron.render
    if target == "huey":
        from z4j_scheduler.exporters import huey as _huey

        return _huey.render
    if target == "arq":
        from z4j_scheduler.exporters import arq as _arq

        return _arq.render
    if target == "taskiq":
        from z4j_scheduler.exporters import taskiq as _taskiq

        return _taskiq.render
    if target == "dramatiq":
        from z4j_scheduler.exporters import dramatiq as _dramatiq

        return _dramatiq.render
    raise typer.BadParameter(
        f"unknown --to {target!r} (expected celery, rq, apscheduler, cron, "
        "huey, arq, taskiq, or dramatiq)",
    )


def _do_import(  # noqa: PLR0911, PLR0912  one literal branch per --from value; tests/release reads them
    *,
    source: str,
    project: str,
    celery_app: str | None,
    django_settings: str | None,
    redis_url: str | None,
    jobstore_url: str | None,
    jobstore_alias: str,
    crontab: str | None,
    task_prefix: str | None,
    has_user_column: bool,
    queue: str | None,
    timezone: str,
    engine: str | None,
    huey_app: str | None = None,
    arq_settings: str | None = None,
    taskiq_broker: str | None = None,
    refused: list[tuple[str, str]] | None = None,
    trust_pickled_jobstore: bool = False,
) -> list[ImportedSchedule]:
    """Dispatch to the right importer based on ``--from`` value.

    Lives in a separate function so the CLI body stays linear and
    easy to read; importer modules are loaded lazily so callers
    don't pay the import cost for paths they don't use.
    """
    src = source.lower()
    if src == "celery":
        if not celery_app:
            raise typer.BadParameter(
                "--celery-app is required for --from celery",
            )
        from z4j_scheduler.importers.celery import (
            read_celery_app,
        )

        return read_celery_app(
            app_path=celery_app,
            project_slug=project,
            engine=engine or "celery",
            default_queue=queue,
            default_timezone=timezone,
        )
    if src == "django-celery-beat":
        if not django_settings:
            raise typer.BadParameter(
                "--django-settings is required for --from django-celery-beat",
            )
        from z4j_scheduler.importers.celery import (
            read_django_celery_beat,
        )

        return read_django_celery_beat(
            django_settings=django_settings,
            project_slug=project,
            engine=engine or "celery",
            default_queue=queue,
        )
    if src == "rq":
        if not redis_url:
            raise typer.BadParameter("--redis-url is required for --from rq")
        from z4j_scheduler.importers.rq import (
            read_rq_scheduler,
        )

        return read_rq_scheduler(
            redis_url=redis_url,
            project_slug=project,
            engine=engine or "rq",
            queue=queue,
            default_timezone=timezone,
            refused=refused,
        )
    if src == "apscheduler":
        if not jobstore_url:
            raise typer.BadParameter(
                "--jobstore-url is required for --from apscheduler",
            )
        from z4j_scheduler.importers.apscheduler import (
            PICKLED_JOBSTORE_REFUSAL,
            read_apscheduler,
        )

        if not trust_pickled_jobstore:
            typer.echo(f"refused: {PICKLED_JOBSTORE_REFUSAL}", err=True)
            raise typer.Exit(code=1)
        typer.echo(
            "warning: --trust-pickled-jobstore: reading the job store runs code stored "
            "in it and may change the table; use it only on a table that only you can write",
            err=True,
        )
        return read_apscheduler(
            jobstore_url=jobstore_url,
            project_slug=project,
            engine=engine or "apscheduler",
            default_queue=queue,
            jobstore_alias=jobstore_alias,
            trust_pickled_jobstore=True,
        )
    if src == "cron":
        if not crontab:
            raise typer.BadParameter("--crontab is required for --from cron")
        if not task_prefix:
            raise typer.BadParameter(
                "--task-prefix is required for --from cron",
            )
        from z4j_scheduler.importers.cron import (
            read_crontab,
        )

        return read_crontab(
            crontab_path=crontab,
            project_slug=project,
            task_prefix=task_prefix,
            engine=engine or "celery",
            queue=queue,
            timezone=timezone,
            has_user_column=has_user_column,
        )
    if src == "huey":
        if not huey_app:
            raise typer.BadParameter("--huey-app is required for --from huey")
        from z4j_scheduler.importers.huey import (
            read_huey_app,
        )

        return read_huey_app(
            app_path=huey_app,
            project_slug=project,
            engine=engine or "huey",
            default_queue=queue,
            default_timezone=timezone,
        )
    if src == "arq":
        if not arq_settings:
            raise typer.BadParameter(
                "--arq-settings is required for --from arq",
            )
        from z4j_scheduler.importers.arq import (
            read_arq_settings,
        )

        return read_arq_settings(
            settings_path=arq_settings,
            project_slug=project,
            engine=engine or "arq",
            default_queue=queue,
            default_timezone=timezone,
        )
    if src == "taskiq":
        if not taskiq_broker:
            raise typer.BadParameter(
                "--taskiq-broker is required for --from taskiq",
            )
        from z4j_scheduler.importers.taskiq import (
            read_taskiq_broker,
        )

        return read_taskiq_broker(
            broker_path=taskiq_broker,
            project_slug=project,
            engine=engine or "taskiq",
            default_queue=queue,
            default_timezone=timezone,
        )
    if src == "dramatiq":
        # Dramatiq has no native scheduler primitive. The importer
        # module always raises with operator guidance; surface that
        # guidance as a clean usage failure instead of a traceback.
        from z4j_scheduler.importers.dramatiq import (
            read_dramatiq,
        )

        try:
            return read_dramatiq()
        except RuntimeError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=2) from exc

    raise typer.BadParameter(
        f"unknown --from {source!r} (expected celery, "
        "django-celery-beat, rq, apscheduler, cron, huey, arq, taskiq, "
        "or dramatiq)",
    )


def main() -> int:
    """Console-script entry point.

    Returns the process exit code so ``__main__.py`` can wrap it
    in :func:`sys.exit`.
    """
    try:
        app()
    except typer.Exit as exc:
        return int(exc.exit_code)
    except SystemExit as exc:
        # Typer raises SystemExit for some flows (--help). Pass code
        # through unchanged.
        if isinstance(exc.code, int):
            return exc.code
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["app", "main"]
