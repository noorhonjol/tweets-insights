FROM eclipse-temurin:11-jdk AS build
WORKDIR /build
COPY project/build.properties project/
COPY build.sbt .
RUN version=$(tr -d '\r' < project/build.properties | awk '{print $NF}') && \
    curl -fsSL --retry 3 "https://repo.maven.apache.org/maven2/org/scala-sbt/sbt-launch/$version/sbt-launch-$version.jar" -o /sbt.jar && \
    printf '[repositories]\nlocal\ncentral: https://repo.maven.apache.org/maven2/\n' > /repositories
COPY src/main src/main
RUN --mount=type=cache,target=/root/.cache/coursier \
    --mount=type=cache,target=/root/.sbt \
    java -Xmx1536m -Dsbt.override.build.repos=true -Dsbt.repository.config=/repositories \
    -jar /sbt.jar package 'export Runtime/dependencyClasspath' > /build.log || { cat /build.log; exit 1; }; \
    mkdir /jars && tail -n 1 /build.log | tr ':' '\n' | grep '^/.*\.jar$' | xargs -d '\n' cp -t /jars && \
    cp target/scala-2.12/*.jar /jars/

FROM eclipse-temurin:11-jre
WORKDIR /app
COPY --from=build /jars/ lib/
CMD ["java", "-Xmx2g", "-cp", "lib/*", "Main"]
