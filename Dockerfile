FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
# 정식 test+bootJar로 검증한 같은 JAR만 런타임 이미지에 넣는다.
ARG NOVEL_JAR=build/libs/translacat-novel-0.0.1-SNAPSHOT.jar
COPY ${NOVEL_JAR} /app/app.jar
RUN useradd --system --uid 10001 novel && mkdir /app/data && chown novel:novel /app/data
USER novel
EXPOSE 8093
ENTRYPOINT ["java", "-Duser.timezone=UTC", "-jar", "/app/app.jar", "--server.address=0.0.0.0"]
