# MLflow tracking server and model registry. Versions come from uv.lock, so the server always
# matches the client the project uses. Build context: the repository root.
FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

FROM python:3.12.16-slim-trixie AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/mlflow UV_PYTHON_DOWNLOADS=never
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --only-group mlflow-server --no-cache

FROM python:3.12.16-slim-trixie
RUN useradd --uid 10001 --create-home mlflow \
    && install --directory --owner=mlflow --group=mlflow /mlartifacts
COPY --from=build /opt/mlflow /opt/mlflow
ENV PATH=/opt/mlflow/bin:$PATH
USER mlflow
WORKDIR /home/mlflow
EXPOSE 5000
# MLFLOW_BACKEND_STORE_URI and the Postgres credentials are set where the container runs.
CMD ["mlflow", "server", "--host", "0.0.0.0", "--port", "5000", "--workers", "2", \
     "--serve-artifacts", "--artifacts-destination", "/mlartifacts"]
