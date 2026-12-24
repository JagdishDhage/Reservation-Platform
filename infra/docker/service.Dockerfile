# One Dockerfile for all 5 services; MODULE picks which jar goes in.
# The jar is built on the host first (`make build`), so the image build only copies a
# file. That keeps `make up` fast and avoids a second Maven cache inside Docker.
FROM eclipse-temurin:25-jre

# curl is used only by the docker-compose healthcheck.
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --no-create-home app

ARG MODULE
WORKDIR /app
COPY ${MODULE}/target/${MODULE}.jar app.jar

# Never run the JVM as root inside the container.
USER app
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
