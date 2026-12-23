# Python services image. Build from the repository root (the schemas/ folder lives there):
#   docker compose -f deploy/compose.yaml --profile collector build collector
FROM python:3.14.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    SKYSTREAM_SCHEMA_DIR=/app/schemas

WORKDIR /app

# Install first (changes rarely) so Docker can reuse this layer when only schemas change.
COPY ingest/pyproject.toml /app/ingest/pyproject.toml
COPY ingest/src /app/ingest/src
RUN pip install /app/ingest

COPY schemas /app/schemas
# Files copied from the Mac can arrive readable only by their owner (root); the service user
# must be able to read the schemas.
RUN chmod -R a+rX /app/schemas

# Never run as root inside the container.
RUN useradd --system --no-create-home --uid 10001 skystream
USER skystream

CMD ["python", "-m", "skystream_ingest.collector"]
