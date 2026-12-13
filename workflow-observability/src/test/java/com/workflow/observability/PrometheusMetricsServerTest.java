
package com.workflow.observability;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.junit.jupiter.api.Assertions.*;

class PrometheusMetricsServerTest {

    @Test
    void shouldExposeMetricsOverHttp() throws Exception {

        PrometheusMeterRegistry registry =
                new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        WorkflowMetrics metrics = new WorkflowMetrics(registry);
        metrics.taskCompleted();

        try (PrometheusMetricsServer server =
                     new PrometheusMetricsServer(
                             registry,
                             "127.0.0.1",
                             0
                     )) {

            server.start();

            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(
                            "http://127.0.0.1:"
                                    + server.getPort()
                                    + "/metrics"
                    ))
                    .GET()
                    .build();

            HttpResponse<String> response =
                    HttpClient.newHttpClient().send(
                            request,
                            HttpResponse.BodyHandlers.ofString()
                    );

            assertEquals(200, response.statusCode());
            assertTrue(response.body().contains("task_executions"));
            assertTrue(response.body().contains("completed"));
        } finally {
            registry.close();
        }
    }
}

