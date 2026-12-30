# Analyst console: nginx with the build of frontend/. Build context: the repository root.
# The build is the same for every CPU, so it runs without emulation.
FROM --platform=$BUILDPLATFORM node:24.24.0-trixie-slim AS build
WORKDIR /build
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/index.html frontend/tsconfig.json frontend/vite.config.ts ./
COPY frontend/public ./public
COPY frontend/src ./src
RUN npm run build

FROM nginx:1.30.9-alpine3.24-slim
COPY frontend/nginx.conf.template /etc/nginx/templates/nginx.conf.template
COPY --from=build /build/dist /usr/share/nginx/html
# API_ADDRESS, the host and port of the API, is set where the container runs. The filter keeps
# nginx's own variables in the template.
ENV NGINX_ENTRYPOINT_LOCAL_RESOLVERS=1 NGINX_ENVSUBST_OUTPUT_DIR=/tmp \
    NGINX_ENVSUBST_FILTER="^(API_ADDRESS|NGINX_LOCAL_RESOLVERS)$"
USER 101
EXPOSE 8080
# The signal of the base image waits for open requests, and a decision stream never ends.
STOPSIGNAL SIGTERM
CMD ["nginx", "-c", "/tmp/nginx.conf", "-g", "daemon off;"]
