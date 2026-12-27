# syntax=docker/dockerfile:1
#
# One Dockerfile for all 5 services; the MODULE build arg picks which jar goes into the image.
# Used by docker-compose (`make up`), by `make k3d-up`, by the AWS script and by CI.
#
#   docker build -f infra/docker/service.Dockerfile --build-arg MODULE=gateway -t reservation-platform/gateway:dev .
#
# Two stages ("multi-stage"):
#   build    a full JDK + Maven compiles every module. Its tools never reach the final image.
#   runtime  only a JRE (no compiler, no Maven, no source code) plus one jar, run as a non-root user.

# ---- Stage 1: build ----------------------------------------------------------------------
FROM eclipse-temurin:25-jdk-alpine AS build
WORKDIR /src
COPY . .
# The cache mount keeps ~/.m2 (downloaded dependencies) between builds without putting it in a
# layer, so a rebuild after a code change does not download the internet again.
# MODULE is NOT declared in this stage on purpose: the stage is then identical for all 5 images,
# and Docker builds it once and reuses it for the other 4.
RUN --mount=type=cache,target=/root/.m2 sh ./mvnw -B -q package -DskipTests

# ---- Stage 2: runtime --------------------------------------------------------------------
# Alpine-based JRE: 315 MB unpacked, against 480 MB for the Ubuntu-based eclipse-temurin:25-jre.
FROM eclipse-temurin:25-jre-alpine

# A fixed numeric user id. Kubernetes' runAsNonRoot can only verify a NUMERIC user; with a name
# such as "app" it refuses to start the pod ("cannot verify user is non-root").
RUN addgroup -S -g 10001 app && adduser -S -D -H -u 10001 -G app app

ARG MODULE
WORKDIR /app
COPY --from=build /src/${MODULE}/target/${MODULE}.jar app.jar

# Never run the JVM as root inside the container.
USER 10001:10001
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
