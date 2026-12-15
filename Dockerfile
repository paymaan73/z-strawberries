# z-strawberries server image.
# Build first on the host:  sbt server/stage dashboard/fastLinkJS
# Then:                      docker build -t z-strawberries .
# Run with a volume:         docker run -d --name zs -p 8080:8080 -v zs-data:/data z-strawberries
# Command line tool:         docker exec zs z-strawberries jobs
# The organization is fixed per image (or per container with -e ZSTRAWBERRIES_ORG=...):
#   docker build --build-arg ZSTRAWBERRIES_ORG=acme --build-arg ZSTRAWBERRIES_ORG_TITLE="Acme Inc" .
FROM eclipse-temurin:21-jre
LABEL org.opencontainers.image.title="z-strawberries" \
      org.opencontainers.image.source="https://github.com/paymaan73/z-strawberries" \
      org.opencontainers.image.licenses="Apache-2.0"
ARG ZSTRAWBERRIES_ORG=default
ARG ZSTRAWBERRIES_ORG_TITLE=
WORKDIR /app
COPY server/target/universal/stage /app
COPY dashboard/target/scala-3.3.7/dashboard-fastopt/main.js /app/dashboard/main.js
ENV ZSTRAWBERRIES_ORG=$ZSTRAWBERRIES_ORG \
    ZSTRAWBERRIES_ORG_TITLE=$ZSTRAWBERRIES_ORG_TITLE \
    ZSTRAWBERRIES_DATA_DIR=/data \
    ZSTRAWBERRIES_DASHBOARD_JS=/app/dashboard/main.js \
    ZSTRAWBERRIES_PORT=8080 \
    PATH=/app/bin:$PATH
# The append-only log (segments + snapshots) lives here: mount it to keep jobs.
VOLUME /data
EXPOSE 8080 9090
CMD ["/app/bin/z-strawberries", "-J-Xmx512m"]
