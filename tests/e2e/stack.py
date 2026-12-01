"""Typed helpers that drive the real Docker Compose stack through the CLI."""

import asyncio
import contextlib
import os
import re
import shutil
import socket
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Final, cast

ROOT: Final = Path(__file__).resolve().parents[2]
OVERRIDE: Final = Path(__file__).with_name("compose.override.yaml")
POLL_SECONDS: Final = 1.0
_CHUNK: Final = 4096
_ID: Final = "[0-9a-f]{32}"
_DISPLAY_LINES: Final = 3
_STOP_SECONDS: Final = 30.0


@dataclass(frozen=True)
class Stack:
    """One isolated Compose project of the harness."""

    project: str
    port: int
    delay_seconds: int

    @property
    def url(self) -> str:
        """MCP endpoint published on the host."""
        return f"http://127.0.0.1:{self.port}/mcp"


@dataclass(frozen=True)
class Displayed:
    """What the client CLI printed for one completed task."""

    task_id: str
    summary: str
    keywords: list[str]


def docker_path() -> str | None:
    """Return the absolute docker executable, if installed."""
    return shutil.which("docker")


def free_port() -> int:
    """Ask the OS for an unused loopback TCP port."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        _, port = cast("tuple[str, int]", sock.getsockname())
    return port


def _command(stack: Stack, *args: str) -> list[str]:
    docker = docker_path()
    if docker is None:  # pragma: no cover - guarded by the module skip
        msg = "docker is not installed"
        raise RuntimeError(msg)
    base = ["-p", stack.project, "-f", "compose.yaml", "-f", str(OVERRIDE)]
    return [docker, "compose", *base, *args]


def _environment(stack: Stack) -> dict[str, str]:
    return {
        **os.environ,
        "MCP_HARNESS_E2E_PORT": str(stack.port),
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


def _displayed(output: str, task_id: str) -> Displayed | None:
    head = f"task {task_id} completed\n"
    _, found, tail = output.replace("\r\n", "\n").partition(head)
    lines = tail.split("\n")
    if not found or len(lines) < _DISPLAY_LINES:
        return None
    summary = lines[0].removeprefix("summary: ").strip()
    words = lines[1].removeprefix("keywords: ").split(",")
    return Displayed(task_id, summary, [word.strip() for word in words])


def run_client(stack: Stack, text: str, timeout: float) -> Displayed:
    """Type `text` into the real client CLI and return its displayed result."""
    argv = _command(stack, "run", "--build", "--rm", "-T", "client-agent")
    return asyncio.run(_run_client(stack, argv, text, timeout))


async def _run_client(
    stack: Stack, argv: list[str], text: str, limit: float
) -> Displayed:
    deadline = time.monotonic() + limit
    client = await asyncio.create_subprocess_exec(
        *argv,
        cwd=ROOT,
        env=_environment(stack),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        if client.stdin is None or client.stdout is None:  # pragma: no cover
            msg = "client pipes were not created"
            raise RuntimeError(msg)
        client.stdin.write(f"{text}\n".encode())
        await client.stdin.drain()
        return await _read_result(stack, client.stdout, deadline)
    finally:
        await _stop(client)


async def _stop(client: asyncio.subprocess.Process) -> None:
    """End the CLI by closing stdin, killing it only if it will not exit."""
    if client.stdin is not None:
        client.stdin.close()
    try:
        async with asyncio.timeout(_STOP_SECONDS):
            _ = await client.wait()
    except TimeoutError:
        client.kill()
        _ = await client.wait()
    if client.stdout is not None:
        _ = await client.stdout.read()


async def _read_result(
    stack: Stack, stdout: asyncio.StreamReader, deadline: float
) -> Displayed:
    pattern = rf"task created {_ID} source=client"
    left = deadline - time.monotonic()
    line = await asyncio.to_thread(wait_for_log, stack, "mcp-server", pattern, left)
    task_id = line.split()[2]
    output = ""
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(deadline - time.monotonic()):
            while chunk := await stdout.read(_CHUNK):
                output += chunk.decode(errors="replace")
                found = _displayed(output, task_id)
                if found is not None:
                    return found
    msg = f"client never displayed task {task_id}; output tail: {output[-600:]!r}"
    raise RuntimeError(msg)
