# Build from the repository root: docker build -f docker/client-agent/Dockerfile .
FROM ghcr.io/astral-sh/uv:0.13.8 AS uv

FROM python:3.14-slim

COPY --from=uv /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1 \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --extra client-agent

COPY src/ ./src/

ENV PATH="/app/.venv/bin:${PATH}" \
    PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

EXPOSE 8001

CMD ["python", "-m", "mcp_harness.client_agent"]
