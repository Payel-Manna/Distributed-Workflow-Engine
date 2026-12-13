
package com.workflow.observability;

import com.sun.net.httpserver.HttpServer;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.Executors;

public class PrometheusMetricsServer implements AutoCloseable {

    private static final String METRICS_PATH = "/metrics";

    private final PrometheusMeterRegistry registry;
    private final HttpServer server;

    public PrometheusMetricsServer(
            PrometheusMeterRegistry registry,
            String host,
            int port
    ) throws IOException {

        this.registry = Objects.requireNonNull(registry);

        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("Invalid port");
        }

        server = HttpServer.create(
                new InetSocketAddress(host, port),
                0
        );

        server.createContext(METRICS_PATH, exchange -> {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                exchange.sendResponseHeaders(405, -1);
                exchange.close();
                return;
            }

            byte[] response = this.registry.scrape()
                    .getBytes(StandardCharsets.UTF_8);

            exchange.getResponseHeaders().set(
                    "Content-Type",
                    "text/plain; version=0.0.4; charset=utf-8"
            );

            exchange.sendResponseHeaders(200, response.length);

            try (var output = exchange.getResponseBody()) {
                output.write(response);
            }
        });

        server.setExecutor(Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(
                    runnable,
                    "prometheus-metrics-http"
            );
            thread.setDaemon(true);
            return thread;
        }));
    }

    public void start() {
        server.start();
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(1);
    }
}
