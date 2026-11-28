FROM eclipse-temurin:27-jdk AS build

WORKDIR /workspace

COPY . .

RUN chmod +x gradlew \
    && ./gradlew :consumer:bootJar --no-daemon \
    && cp "$(find consumer/build/libs -maxdepth 1 -name '*.jar' ! -name '*-plain.jar' | head -n 1)" /workspace/app.jar

FROM eclipse-temurin:27-jre

WORKDIR /app

ENV JAVA_OPTS="-Xms64m -Xmx256m"

COPY --from=build /workspace/app.jar /app/app.jar

EXPOSE 8080

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
