
FROM eclipse-temurin:25-jre

WORKDIR /app

RUN groupadd --system --gid 10001 fleet \
    && useradd --system --uid 10001 \
       --gid fleet fleet

COPY --chown=10001:10001 target/fleet-ingestion-service-1.0.0-SNAPSHOT.jar app.jar

USER 10001:10001

EXPOSE 8081

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
