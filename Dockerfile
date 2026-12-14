# z-strawberries server image.
# Build first on the host:  sbt server/stage dashboard/fastLinkJS
# Then:                      docker build -t z-strawberries .
# Run with a volume:         docker run -d --name zs -p 8080:8080 -v zs-data:/data z-strawberries
# Command line tool:         docker exec zs z-strawberries jobs
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY server/target/universal/stage /app
COPY dashboard/target/scala-3.3.7/dashboard-fastopt/main.js /app/dashboard/main.js
ENV ZSTRAWBERRIES_DATA_DIR=/data \
    ZSTRAWBERRIES_DASHBOARD_JS=/app/dashboard/main.js \
    ZSTRAWBERRIES_PORT=8080 \
    PATH=/app/bin:$PATH
# The append-only log (segments + snapshots) lives here: mount it to keep jobs.
VOLUME /data
EXPOSE 8080 9090
CMD ["/app/bin/z-strawberries", "-J-Xmx512m"]
