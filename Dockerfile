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


