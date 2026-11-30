# syntax=docker/dockerfile:1
# One image runs both programs: the FlowControl server (default) and the provider simulator (see compose.yaml)

# Stage 1: build the jar with the full JDK and the Maven wrapper
FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY mvnw pom.xml ./
COPY .mvn .mvn
COPY src src
# The cache mount keeps downloaded libraries between builds without putting them in an image layer
RUN --mount=type=cache,target=/root/.m2 sh ./mvnw -q package -DskipTests

# Stage 2: only a JRE and the jar, so the image carries no compiler, sources or Maven
FROM eclipse-temurin:25-jre
WORKDIR /app
# curl for Compose's healthchecks (the JRE image has none); a system user, so the server doesn't run as root
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/* && useradd --system app
COPY --from=build /src/target/flowcontrol-0.1.0-SNAPSHOT.jar app.jar
USER app
EXPOSE 8080 9090
ENTRYPOINT ["java"]
CMD ["-jar", "app.jar"]
