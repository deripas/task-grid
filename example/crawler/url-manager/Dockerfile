# url-manager image: copies the build output, run ./mvnw package first (make stand does). Context - this directory.
FROM eclipse-temurin:25-jre
RUN groupadd --system --gid 10001 app && useradd --system --uid 10001 --gid app --no-create-home app
WORKDIR /app
COPY target/url-manager.jar ./
# HTTP (actuator, POST /fetch), gRPC of the node for runners, Pekko remoting (cluster mode)
EXPOSE 8080 9090 25520
USER app
# the heap follows the memory limit of the container; an -Xmx in JAVA_TOOL_OPTIONS overrides it
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "--enable-native-access=ALL-UNNAMED", "-jar", "/app/url-manager.jar"]
