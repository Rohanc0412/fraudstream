# HTTP API. Versions come from uv.lock. Build context: the repository root.
FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

FROM python:3.12.16-slim-trixie AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/api UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --only-group api --no-cache

FROM python:3.12.16-slim-trixie
# LightGBM needs the OpenMP runtime. Debian keeps only the newest build of a package, so a pinned
# version would soon break this image.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install --yes --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home api
COPY --from=build /opt/api /opt/api
WORKDIR /app
COPY config ./config
COPY src ./src
# One thread per prediction: more only add waiting when a model scores a single row.
ENV PATH=/opt/api/bin:$PATH PYTHONPATH=/app/src PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    OMP_NUM_THREADS=1
USER 10001
EXPOSE 8000
# The connection settings are set where the container runs. A decision stream never ends by itself, so
# a stop waits only a few seconds for open ones.
CMD ["uvicorn", "--factory", "fraudstream.serving.api.app:create_app", \
     "--host", "0.0.0.0", "--port", "8000", \
     "--timeout-graceful-shutdown", "3"]
