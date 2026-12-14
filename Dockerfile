# syntax=docker/dockerfile:1.7

# Единый образ для всех сервисов проекта.
# Сборка: docker build --build-arg MODULE=ingress-service --build-arg PORT=8082 -t charging/ingress-service .
# Контекст — корень репозитория: Gradle собирает модуль вместе с :contracts.

ARG MODULE=ingress-service

FROM eclipse-temurin:21-jdk AS build

ARG MODULE
ENV GRADLE_USER_HOME=/root/.gradle

WORKDIR /workspace
COPY . .
RUN test -n "${MODULE}" && test -d "/workspace/${MODULE}"
RUN chmod +x gradlew
RUN --mount=type=cache,target=/root/.gradle \
    ./gradlew ":${MODULE}:bootJar" --no-daemon --console=plain
RUN set -eux; \
    jar="$(find "/workspace/${MODULE}/build/libs" -maxdepth 1 -name '*.jar' ! -name '*-plain.jar' | head -n 1)"; \
    test -n "${jar}"; \
    cp "${jar}" /workspace/app.jar

FROM eclipse-temurin:21-jre

ARG MODULE
ARG PORT=8080

ENV SERVER_PORT=${PORT} \
    JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"

RUN groupadd --system app && useradd --system --gid app --home-dir /app --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=build /workspace/app.jar /app/app.jar
RUN chown -R app:app /app

USER app
EXPOSE ${PORT}

# Проверка живости порта без внешних утилит: /dev/tcp есть в bash.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD bash -c "exec 3<>/dev/tcp/127.0.0.1/${SERVER_PORT}" || exit 1

ENTRYPOINT ["sh", "-c", "exec java ${JAVA_OPTS} -jar /app/app.jar"]

LABEL org.opencontainers.image.title="charging-stations-${MODULE}" \
      org.opencontainers.image.source="https://github.com/maksimzhalezniakovich/ChargingStationVehicles"
