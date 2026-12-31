# The Java API. Build the jar first, then the image, from the repository root:
#   (cd api && gradle bootJar) && docker compose -f deploy/compose.yaml --profile api build api
# Only a Java runtime is in the image, not Gradle or the source.
FROM eclipse-temurin:25.0.5.1_2-jre-noble

WORKDIR /app
COPY --chmod=444 api/build/libs/skystream-api-0.1.0.jar app.jar

# Never run as root inside the container.
USER 10001

# Heap 384 MB of the 550 MB limit (docs/design.md); the rest is for threads, buffers and classes.
# ExitOnOutOfMemoryError: a broken API must stop, so that Docker restarts it.
ENTRYPOINT ["java", "-Xmx384m", "-XX:+ExitOnOutOfMemoryError", "-jar", "app.jar"]
