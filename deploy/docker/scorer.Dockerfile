# Scoring consumer; Kubernetes Jobs run the topics, migrations and replayer modules from the same
# image. Versions come from uv.lock, so the scorer runs the model with the same LightGBM
# that trained it. Build context: the repository root.
FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

FROM python:3.12.16-slim-trixie AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/scorer UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --only-group scorer --no-cache

FROM python:3.12.16-slim-trixie
# LightGBM needs the OpenMP runtime. Debian keeps only the newest build of a package, so a pinned
# version would soon break this image.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install --yes --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home scorer
COPY --from=build /opt/scorer /opt/scorer
WORKDIR /app
COPY config ./config
COPY migrations ./migrations
COPY src ./src
# One thread per prediction: more only add waiting when a model scores a single row.
ENV PATH=/opt/scorer/bin:$PATH PYTHONPATH=/app/src PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    OMP_NUM_THREADS=1
USER 10001
EXPOSE 8000
# The connection settings are set where the container runs.
ENTRYPOINT ["python", "-m", "fraudstream.streaming.scoring_consumer"]
