# Build:  docker build --target api    -t workflow-api .
#         docker build --target worker -t workflow-worker .
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
RUN mvn -B -q -DskipTests package dependency:copy-dependencies

FROM eclipse-temurin:21-jre AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* && useradd --system workflow
WORKDIR /app

FROM runtime AS api
COPY --from=build /src/workflow-api/target/*.jar /src/workflow-api/target/dependency/*.jar ./
USER workflow
EXPOSE 8080 9465
ENTRYPOINT ["java", "-cp", "/app/*", "com.workflow.api.application.WorkflowApiApplication"]

FROM runtime AS worker
COPY --from=build /src/workflow-persistence/target/*.jar /src/workflow-persistence/target/dependency/*.jar ./
USER workflow
EXPOSE 9464
ENTRYPOINT ["java", "-cp", "/app/*", "com.workflow.persistence.application.WorkflowWorkerApplication"]
