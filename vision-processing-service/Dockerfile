
FROM eclipse-temurin:25-jre

WORKDIR /app

RUN groupadd --system --gid 10001 fleet \
    && useradd --system --uid 10001 \
       --gid fleet fleet

COPY --chown=10001:10001 target/vision-processing-service-1.0.0-SNAPSHOT.jar app.jar

USER 10001:10001

EXPOSE 8082

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
