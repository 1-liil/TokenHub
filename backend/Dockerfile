# Multi-stage build for TokenHub Backend (Spring Boot 2.3 / Java 8)
# Build stage: compiles & bakes T3 build stamp (git.sha / branch / dirty / build.time)
FROM maven:3.9.9-eclipse-temurin-8 AS builder

WORKDIR /build

# Use Aliyun public mirror inside build container for fast, reliable dependency resolution
RUN mkdir -p /root/.m2 && cat <<'EOF' > /root/.m2/settings.xml
<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0">
  <mirrors>
    <mirror>
      <id>aliyunmaven</id>
      <mirrorOf>central</mirrorOf>
      <name>Aliyun Central Mirror</name>
      <url>https://maven.aliyun.com/repository/public</url>
    </mirror>
  </mirrors>
</settings>
EOF

# 1. Cache Maven dependencies in a separate layer before copying source code
COPY pom.xml .
RUN mvn -B -q dependency:go-offline || true

# 2. Copy sources and build traceable Spring Boot fat jar
COPY src ./src

ARG GIT_SHA=unknown
ARG GIT_BRANCH=unknown
ARG GIT_DIRTY=0
ARG BUILD_TIME=unknown

RUN mvn -B -q clean package -DskipTests \
    -Dgit.sha="${GIT_SHA}" \
    -Dgit.branch="${GIT_BRANCH}" \
    -Dgit.dirty="${GIT_DIRTY}" \
    -Dbuild.time="${BUILD_TIME}"

# Runtime stage: slim JRE 8 on Alpine, non-root user, container-aware JVM flags
FROM eclipse-temurin:8-jre-alpine

RUN apk add --no-cache tzdata curl \
    && addgroup -g 10001 -S tokenhub \
    && adduser -u 10001 -S tokenhub -G tokenhub

WORKDIR /app

COPY --from=builder --chown=10001:10001 /build/target/tokenhub-backend-0.0.1-SNAPSHOT.jar /app/app.jar

ENV TZ=Asia/Shanghai \
    SPRING_PROFILES_ACTIVE=k8s \
    JAVA_OPTS="-XX:+UseContainerSupport -XX:InitialRAMPercentage=50.0 -XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError -Dfile.encoding=UTF-8"

USER 10001:10001

EXPOSE 8080

# Use `exec` so Java runs as PID 1 and directly receives SIGTERM from Kubernetes
# to trigger Spring Boot graceful shutdown instead of being swallowed by sh.
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar --spring.config.name=tokenhub-env --spring.profiles.active=${SPRING_PROFILES_ACTIVE}"]
