
package com.workflow.api.http;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.workflow.api.service.WorkflowQueryService;
import com.workflow.api.service.WorkflowSubmissionService;
import com.workflow.persistence.model.TaskExecutionData;
import com.workflow.persistence.service.WorkflowCancellationService;
import com.workflow.persistence.service.WorkflowCancellationService.WorkflowCancellationConflictException;
import com.workflow.persistence.service.WorkflowCancellationService.WorkflowExecutionNotFoundException;
import com.workflow.persistence.service.WorkflowPauseService;
import com.workflow.persistence.service.WorkflowPauseService.WorkflowPauseConflictException;
import com.workflow.persistence.service.WorkflowPauseService.WorkflowPauseNotFoundException;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class WorkflowApiServer implements AutoCloseable {

    private static final int MAX_REQUEST_BYTES = 1_048_576;

    private final HttpServer server;
    private final ExecutorService executor;
    private final ObjectMapper objectMapper;

    private final WorkflowSubmissionService submissionService;
    private final WorkflowQueryService queryService;
    private final WorkflowCancellationService cancellationService;
    private final WorkflowPauseService pauseService;

    // Backward-compatible constructor.
    public WorkflowApiServer(
            String host,
            int port,
            ObjectMapper objectMapper,
            WorkflowSubmissionService submissionService,
            WorkflowQueryService queryService
    ) throws IOException {
        this(
                host,
                port,
                objectMapper,
                submissionService,
                queryService,
                null,
                null
        );
    }

    // Backward-compatible constructor with cancellation support.
    public WorkflowApiServer(
            String host,
            int port,
            ObjectMapper objectMapper,
            WorkflowSubmissionService submissionService,
            WorkflowQueryService queryService,
            WorkflowCancellationService cancellationService
    ) throws IOException {
        this(
                host,
                port,
                objectMapper,
                submissionService,
                queryService,
                cancellationService,
                null
        );
    }

    // Production constructor with cancellation and pause/resume support.
    public WorkflowApiServer(
            String host,
            int port,
            ObjectMapper objectMapper,
            WorkflowSubmissionService submissionService,
            WorkflowQueryService queryService,
            WorkflowCancellationService cancellationService,
            WorkflowPauseService pauseService
    ) throws IOException {

        this.objectMapper = objectMapper;
        this.submissionService = submissionService;
        this.queryService = queryService;
        this.cancellationService = cancellationService;
        this.pauseService = pauseService;

        this.server = HttpServer.create(
                new InetSocketAddress(host, port),
                0
        );

        this.executor = Executors.newFixedThreadPool(8);
        this.server.setExecutor(executor);

        server.createContext("/health", this::handleHealth);
        server.createContext("/api/workflows", this::handleWorkflows);
    }

    /**
     * Adds GET /health/broker. It is separate from /health because workers
     * keep polling without a broker, so its loss does not make the API unready.
     *
     * @param status returns "UP", "DOWN" or "DISABLED"
     */
    public void addBrokerHealthCheck(Supplier<String> status) {
        server.createContext("/health/broker", exchange -> {
            if (!"GET".equals(exchange.getRequestMethod())) {
                sendError(exchange, 405, "Method not allowed");
                return;
            }

            String current = status.get();

            sendJson(exchange, "DOWN".equals(current) ? 503 : 200,
                    Map.of("status", current, "service", "rabbitmq"));
        });
    }

    public void start() {
        server.start();

        System.out.println(
                "Workflow API listening on http://"
                        + server.getAddress().getHostString()
                        + ":"
                        + server.getAddress().getPort()
        );
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            sendError(exchange, 405, "Method not allowed");
            return;
        }

        sendJson(exchange, 200, Map.of(
                "status", "UP",
                "service", "workflow-api"
        ));
    }

    private void handleWorkflows(HttpExchange exchange) throws IOException {

        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();

        try {
            if ("/api/workflows".equals(path)) {
                if (!"POST".equals(method)) {
                    sendError(exchange, 405, "Method not allowed");
                    return;
                }

                handleSubmission(exchange);
                return;
            }

            if (!path.startsWith("/api/workflows/")) {
                sendError(exchange, 404, "Endpoint not found");
                return;
            }

            String remainder = path.substring(
                    "/api/workflows/".length()
            );

            String[] segments = remainder.split("/");

            if (segments.length < 1
                    || segments.length > 2
                    || segments[0].isBlank()) {
                sendError(exchange, 404, "Endpoint not found");
                return;
            }

            UUID executionId;

            try {
                executionId = UUID.fromString(segments[0]);
            } catch (IllegalArgumentException exception) {
                sendError(exchange, 400, "Invalid execution ID");
                return;
            }

            if (segments.length == 2 && "tasks".equals(segments[1])) {
                if (!"GET".equals(method)) {
                    sendError(exchange, 405, "Method not allowed");
                    return;
                }

                handleTaskQuery(exchange, executionId);
                return;
            }

            if (segments.length == 2 && "cancel".equals(segments[1])) {
                if (!"POST".equals(method)) {
                    sendError(exchange, 405, "Method not allowed");
                    return;
                }

                handleCancellation(exchange, executionId);
                return;
            }

            if (segments.length == 2 && "pause".equals(segments[1])) {
                if (!"POST".equals(method)) {
                    sendError(exchange, 405, "Method not allowed");
                    return;
                }

                handlePause(exchange, executionId);
                return;
            }

            if (segments.length == 2 && "resume".equals(segments[1])) {
                if (!"POST".equals(method)) {
                    sendError(exchange, 405, "Method not allowed");
                    return;
                }

                handleResume(exchange, executionId);
                return;
            }

            if (segments.length == 1) {
                if (!"GET".equals(method)) {
                    sendError(exchange, 405, "Method not allowed");
                    return;
                }

                handleWorkflowQuery(exchange, executionId);
                return;
            }

            sendError(exchange, 404, "Endpoint not found");

        } catch (SQLException exception) {
            exception.printStackTrace();
            sendError(exchange, 500, "Database operation failed");

        } catch (Exception exception) {
            exception.printStackTrace();
            sendError(exchange, 500, "Internal server error");
        }
    }

    private void handleCancellation(
            HttpExchange exchange,
            UUID executionId
    ) throws IOException, SQLException {

        if (cancellationService == null) {
            sendError(
                    exchange,
                    501,
                    "Workflow cancellation is not configured"
            );
            return;
        }

        try {
            WorkflowCancellationService.CancellationResult result =
                    cancellationService.cancel(executionId);

            int responseStatus = "CANCELLING".equals(result.status())
                    ? 202
                    : 200;

            sendJson(exchange, responseStatus, result);

        } catch (WorkflowExecutionNotFoundException exception) {
            sendError(exchange, 404, exception.getMessage());

        } catch (WorkflowCancellationConflictException exception) {
            sendError(exchange, 409, exception.getMessage());
        }
    }

    private void handlePause(
            HttpExchange exchange,
            UUID executionId
    ) throws IOException, SQLException {

        if (pauseService == null) {
            sendError(
                    exchange,
                    501,
                    "Workflow pause is not configured"
            );
            return;
        }

        try {
            WorkflowPauseService.PauseResult result =
                    pauseService.pause(executionId);

            int responseStatus = "PAUSING".equals(result.status())
                    ? 202
                    : 200;

            sendJson(exchange, responseStatus, result);

        } catch (WorkflowPauseNotFoundException exception) {
            sendError(exchange, 404, exception.getMessage());

        } catch (WorkflowPauseConflictException exception) {
            sendError(exchange, 409, exception.getMessage());
        }
    }

    private void handleResume(
            HttpExchange exchange,
            UUID executionId
    ) throws IOException, SQLException {

        if (pauseService == null) {
            sendError(
                    exchange,
                    501,
                    "Workflow resume is not configured"
            );
            return;
        }

        try {
            WorkflowPauseService.PauseResult result =
                    pauseService.resume(executionId);

            sendJson(exchange, 200, result);

        } catch (WorkflowPauseNotFoundException exception) {
            sendError(exchange, 404, exception.getMessage());

        } catch (WorkflowPauseConflictException exception) {
            sendError(exchange, 409, exception.getMessage());
        }
    }

    private void handleSubmission(HttpExchange exchange)
            throws IOException, SQLException {

        String requestBody;

        try {
            requestBody = readRequestBody(exchange.getRequestBody());

        } catch (RequestTooLargeException exception) {
            sendError(exchange, 413, exception.getMessage());
            return;
        }

        String idempotencyKey = exchange.getRequestHeaders()
                .getFirst("Idempotency-Key");

        try {
            String timeoutHeader = exchange.getRequestHeaders()
                    .getFirst("Workflow-Timeout-Millis");

            Duration timeout = null;

            if (timeoutHeader != null && !timeoutHeader.isBlank()) {
                try {
                    long timeoutMillis =
                            Long.parseLong(timeoutHeader.trim());

                    if (timeoutMillis <= 0) {
                        throw new IllegalArgumentException(
                                "Workflow-Timeout-Millis must be greater than zero"
                        );
                    }

                    timeout = Duration.ofMillis(timeoutMillis);

                } catch (NumberFormatException exception) {
                    throw new IllegalArgumentException(
                            "Workflow-Timeout-Millis must be a valid integer",
                            exception
                    );
                }
            }

            String traceparent = exchange.getRequestHeaders()
           .getFirst("traceparent");

            String tracestate = exchange.getRequestHeaders()
             .getFirst("tracestate");

            WorkflowSubmissionService.SubmissionResult result =
               submissionService.submit(
                requestBody,
                idempotencyKey,
                timeout,
                traceparent,
                tracestate
        );
            sendJson(exchange, 202, result);

        } catch (com.workflow.api.service.IdempotencyConflictException exception) {
            sendError(exchange, 409, exception.getMessage());

        } catch (com.workflow.core.exception.WorkflowParseException
                 | com.workflow.core.exception.InvalidWorkflowException
                 | IllegalArgumentException exception) {

            sendError(exchange, 400, exception.getMessage());
        }
    }

    private void handleWorkflowQuery(
            HttpExchange exchange,
            UUID executionId
    ) throws IOException, SQLException {

        var workflow = queryService.getWorkflow(executionId);

        if (workflow.isEmpty()) {
            sendError(exchange, 404, "Workflow execution not found");
            return;
        }

        sendJson(exchange, 200, workflow.get());
    }

    private void handleTaskQuery(
            HttpExchange exchange,
            UUID executionId
    ) throws IOException, SQLException {

        var workflow = queryService.getWorkflow(executionId);

        if (workflow.isEmpty()) {
            sendError(exchange, 404, "Workflow execution not found");
            return;
        }

        List<TaskExecutionData> tasks =
                queryService.getTasks(executionId);

        sendJson(exchange, 200, tasks);
    }

    private String readRequestBody(InputStream inputStream)
            throws IOException {

        byte[] bytes = inputStream.readNBytes(MAX_REQUEST_BYTES + 1);

        if (bytes.length > MAX_REQUEST_BYTES) {
            throw new RequestTooLargeException(
                    "Request body exceeds 1 MB"
            );
        }

        return new String(bytes, StandardCharsets.UTF_8);
    }

    private void sendError(
            HttpExchange exchange,
            int status,
            String message
    ) throws IOException {

        sendJson(exchange, status, Map.of(
                "error",
                message == null ? "Request failed" : message
        ));
    }

    private void sendJson(
            HttpExchange exchange,
            int status,
            Object body
    ) throws IOException {

        byte[] response = objectMapper.writeValueAsBytes(body);

        exchange.getResponseHeaders().set(
                "Content-Type",
                "application/json; charset=utf-8"
        );

        exchange.getResponseHeaders().set(
                "X-Content-Type-Options",
                "nosniff"
        );

        exchange.sendResponseHeaders(status, response.length);

        try (var output = exchange.getResponseBody()) {
            output.write(response);
        }
    }

    @Override
    public void close() {
        server.stop(1);
        executor.shutdown();
    }

    private static final class RequestTooLargeException
            extends IOException {

        private RequestTooLargeException(String message) {
            super(message);
        }
    }
}
