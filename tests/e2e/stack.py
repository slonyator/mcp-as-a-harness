"""Typed helpers that drive the real Docker Compose stack through the CLI."""

import asyncio
import os
import re
import shutil
import socket
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Final, cast

import pytest

ROOT: Final = Path(__file__).resolve().parents[2]
OVERRIDE: Final = Path(__file__).with_name("compose.override.yaml")
POLL_SECONDS: Final = 1.0
_ID: Final = "[0-9a-f]{32}"
TIMER_DELAY_SECONDS: Final = 20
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
    delay_seconds: int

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


# For every module that needs the real stack.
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
    if docker is None:  # pragma: no cover - guarded by the module skip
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
        "MCP_HARNESS_AUTONOMOUS_DELAY_SECONDS": str(stack.delay_seconds),
    }


async def _exec(argv: list[str], env: dict[str, str], limit: float) -> str:
    process = await asyncio.create_subprocess_exec(
        *argv,
        cwd=ROOT,
        env=env,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    if process.stdout is None:  # pragma: no cover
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
    if process.returncode != 0:
        msg = f"{argv[3:6]} failed with exit code {process.returncode}"
        raise RuntimeError(msg)
    return stdout.decode(errors="replace")


def compose(stack: Stack, *args: str, timeout: float = 600) -> str:
    """Run a compose subcommand to completion and return its stdout."""
    argv = _command(stack, *args)
    return asyncio.run(_exec(argv, _environment(stack), timeout))


def started_at(stack: Stack, service: str) -> str:
    """When the service's container last started."""
    container = compose(stack, "ps", "-q", service).strip()
    argv = [_docker(), "inspect", "--format", "{{.State.StartedAt}}", container]
    return asyncio.run(_exec(argv, _environment(stack), 60)).strip()


def logs(stack: Stack, service: str) -> str:
    """Return the plain-text logs of one service."""
    return compose(stack, "logs", "--no-color", service)


def wait_for_log(stack: Stack, service: str, pattern: str, timeout: float) -> str:
    """Poll a service's logs until `pattern` matches, or fail on timeout."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        match = re.search(pattern, logs(stack, service))
        if match:
            return match.group(0)
        time.sleep(POLL_SECONDS)
    msg = f"{service} never logged {pattern!r} within {timeout} s"
    raise TimeoutError(msg)


def timer_task_id(stack: Stack, timeout: float) -> str:
    """Wait for and return the ID of the timer-created task."""
    pattern = rf"task created {_ID} source=timer"
    return wait_for_log(stack, "mcp-server", pattern, timeout).split()[2]
