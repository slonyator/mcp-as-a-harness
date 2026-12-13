"""Typed helpers that drive the real Docker Compose stack through the CLI."""

import asyncio
import logging
import os
import re
import shutil
import socket
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Final, cast

import pytest

ROOT: Final = Path(__file__).resolve().parents[2]
OVERRIDE: Final = Path(__file__).with_name("compose.override.yaml")
LOGGER = logging.getLogger(__name__)
SERVICES: Final = ("mcp-server", "server-agent", "client-agent")
SUBSCRIBED: Final = r"subscribed to task\.created"
POLL_SECONDS: Final = 1.0
STOP_GRACE_SECONDS: Final = "10"
STARTUP_TIMEOUT: Final = 180.0
LLM_TIMEOUT: Final = 240.0
TEXT: Final = (
    "Honeybees pollinate flowers and crops, and the collapse of bee colonies "
    "threatens global food production."
)


@dataclass(frozen=True)
class Stack:
    """One isolated Compose project of the harness."""

    project: str
    port: int
    client_port: int

    @property
    def url(self) -> str:
        """MCP endpoint published on the host."""
        return f"http://127.0.0.1:{self.port}/mcp"

    @property
    def client_url(self) -> str:
        """Client agent API published on the host."""
        return f"http://127.0.0.1:{self.client_port}"


def docker_path() -> str | None:
    """Return the absolute docker executable, if installed."""
    return shutil.which("docker")


STACK_MARKS: Final = (
    pytest.mark.asyncio,
    pytest.mark.skipif(
        os.environ.get("MCP_HARNESS_E2E") != "1",
        reason="set MCP_HARNESS_E2E=1 (or run `make e2e`) to run the real stack",
    ),
    pytest.mark.skipif(docker_path() is None, reason="docker is not installed"),
)


def free_port() -> int:
    """Ask the OS for an unused loopback TCP port."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        _, port = cast("tuple[str, int]", sock.getsockname())
    return port


def _docker() -> str:
    docker = docker_path()
    if docker is None:
        msg = "docker is not installed"
        raise RuntimeError(msg)
    return docker


def _command(stack: Stack, *args: str) -> list[str]:
    base = ["-p", stack.project, "-f", "compose.yaml", "-f", str(OVERRIDE)]
    return [_docker(), "compose", *base, *args]


def _environment(stack: Stack) -> dict[str, str]:
    return {
        **os.environ,
        "MCP_HARNESS_E2E_PORT": str(stack.port),
        "MCP_HARNESS_E2E_CLIENT_PORT": str(stack.client_port),
    }


async def _exec(argv: list[str], env: dict[str, str], limit: float) -> str:
    process = await asyncio.create_subprocess_exec(
        *argv,
        cwd=ROOT,
        env=env,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    if process.stdout is None:
        msg = "stdout pipe was not created"
        raise RuntimeError(msg)
    try:
        async with asyncio.timeout(limit):
            stdout = await process.stdout.read()
            _ = await process.wait()
    except TimeoutError:
        process.kill()
        _ = await process.wait()
        raise
    output = stdout.decode(errors="replace")
    if process.returncode != 0:
        msg = f"{argv[3:6]} failed with exit code {process.returncode}\n{output}"
        raise RuntimeError(msg)
    return output


def compose(stack: Stack, *args: str, timeout: float = 600) -> str:
    """Run a compose subcommand to completion and return its stdout."""
    argv = _command(stack, *args)
    return asyncio.run(_exec(argv, _environment(stack), timeout))


@dataclass(frozen=True)
class Lifetime:
    """A service container and the start of the process now running in it."""

    service: str
    container: str
    start: str


def timestamp() -> str:
    """An operation boundary in UTC for matching Docker and hosted records."""
    return datetime.now(UTC).isoformat()


def service_lifetime(stack: Stack, service: str) -> Lifetime:
    """Identify the running container and inspect its start timestamp."""
    container = compose(stack, "ps", "-q", service).strip()
    return Lifetime(service, container, started_at(stack, container))


def started_at(stack: Stack, container: str) -> str:
    """When the identified container last started."""
    return container_time(stack, container, "{{.State.StartedAt}}")


def container_time(stack: Stack, container: str, field: str) -> str:
    """Read a timestamp from the selected container's state."""
    argv = [_docker(), "inspect", "--format", field, container]
    return asyncio.run(_exec(argv, _environment(stack), 60)).strip()


def logs(
    stack: Stack, *services: str, since: str | None = None, until: str | None = None
) -> str:
    """Return timestamped log lines in order across the selected services."""
    bounds = ("--since", since) if since is not None else ()
    end = ("--until", until) if until is not None else ()
    output = compose(
        stack,
        "logs",
        "--no-color",
        "--no-log-prefix",
        "--timestamps",
        *bounds,
        *end,
        *services,
    )
    return "\n".join(sorted(output.splitlines()))


def end_lifetimes(stack: Stack, operation: str, *lifetimes: Lifetime) -> dict[str, str]:
    """Stop or restart services and read their old lifetime's flush evidence."""
    if not lifetimes:
        return {}
    before = timestamp()
    stopped: dict[str, str] = {}
    missing: list[str] = []
    try:
        _ = compose(
            stack,
            operation,
            "--timeout",
            STOP_GRACE_SECONDS,
            *(life.service for life in lifetimes),
        )
    finally:
        after = timestamp()
        for life in lifetimes:
            until = (
                started_at(stack, life.container)
                if operation == "restart"
                else container_time(stack, life.container, "{{.State.FinishedAt}}")
            )
            output = logs(stack, life.service, since=life.start, until=until)
            drain = [line for line in output.splitlines() if "Telemetry flush" in line]
            LOGGER.info(
                "%s project=%s %s lifetime_end=%s operation=%s to %s flush=%s",
                operation,
                stack.project,
                life,
                until,
                before,
                after,
                drain,
            )
            stopped[life.service] = output
            if len(drain) != 1 or "Telemetry flush completed" not in drain[0]:
                LOGGER.error("Missing drain for %s. Lifetime logs:\n%s", life, output)
                missing.append(life.service)
    assert not missing, f"{operation} missing successful telemetry flush: {missing}"
    return stopped


def wait_for_log(
    stack: Stack,
    service: str,
    pattern: str,
    timeout: float,
    *,
    since: str | None = None,
) -> str:
    """Poll for a matching log line within the selected lifetime."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        match = re.search(pattern, logs(stack, service, since=since))
        if match:
            return match.group(0)
        time.sleep(POLL_SECONDS)
    msg = f"{service} never logged {pattern!r} within {timeout} s"
    raise TimeoutError(msg)
