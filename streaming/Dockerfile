# Image untuk producer & consumer mode streaming (Fase 4).
# Hanya memasang dependency group `streaming` (confluent-kafka + httpx),
# bukan dbt/streamlit, supaya image kecil.
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

WORKDIR /app
ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --only-group streaming --no-install-project

COPY ingestion ./ingestion
COPY streaming ./streaming

ENV PATH="/app/.venv/bin:$PATH"
CMD ["python", "-m", "streaming.consumer"]
