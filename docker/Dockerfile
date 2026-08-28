# Shared multi-stage build for all three Transit Pulse services.
#
# One Dockerfile rather than three near-identical ones: the module to build is a build argument,
# and everything before that argument is used stays cacheable and shared across the three images.
#
# Build context is the PROJECT ROOT, not this directory:
#   docker build -f docker/Dockerfile --build-arg MODULE=ingest-service .

# ---------------------------------------------------------------------------
# Stage 1: build
# ---------------------------------------------------------------------------
FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /build

# Poms first, on their own layer. Dependencies only re-resolve when a pom changes, so ordinary
# source edits reuse the cached dependency layer instead of re-downloading the internet.
COPY pom.xml ./
COPY transit-common/pom.xml transit-common/
COPY ingest-service/pom.xml ingest-service/
COPY delay-processor/pom.xml delay-processor/
COPY alert-service/pom.xml alert-service/

# Best-effort warm-up. It is allowed to fail: go-offline cannot always resolve every plugin, and
# a cold cache must not break the build.
RUN mvn -B -q dependency:go-offline -DskipTests || true

COPY transit-common/ transit-common/
COPY ingest-service/ ingest-service/
COPY delay-processor/ delay-processor/
COPY alert-service/ alert-service/

# Declared here, after the shared layers, so all three images share everything above.
ARG MODULE
RUN mvn -B -pl ${MODULE} -am package -DskipTests

# ---------------------------------------------------------------------------
# Stage 2: runtime
# ---------------------------------------------------------------------------
FROM eclipse-temurin:21-jre AS runtime

# curl is here for the compose healthchecks, not for the application.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# Never run as root in a container that talks to the network.
RUN groupadd --system transit && useradd --system --gid transit --home /app transit

WORKDIR /app

ARG MODULE
COPY --from=build /build/${MODULE}/target/*.jar /app/app.jar

# Kafka Streams writes RocksDB state here; mounted as a volume for the processor.
RUN mkdir -p /app/state && chown -R transit:transit /app

USER transit

# Container memory, not host memory, decides the heap.
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+UseContainerSupport"

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
