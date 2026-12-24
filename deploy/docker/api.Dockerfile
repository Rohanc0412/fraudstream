# HTTP API. Versions come from uv.lock. Build context: the repository root.
FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

FROM python:3.12.16-slim-trixie AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/api UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --only-group api --no-cache

FROM python:3.12.16-slim-trixie
RUN useradd --uid 10001 --create-home api
COPY --from=build /opt/api /opt/api
WORKDIR /app
COPY src ./src
ENV PATH=/opt/api/bin:$PATH PYTHONPATH=/app/src PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
EXPOSE 8000
CMD ["uvicorn", "--factory", "fraudstream.serving.api.app:create_app", \
     "--host", "0.0.0.0", "--port", "8000"]
