package com.workflow.observability;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapSetter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;

import java.util.HashMap;
import java.util.Map;

public final class WorkflowTracing implements AutoCloseable {

    private static final TextMapGetter<Map<String, String>> GETTER =
            new TextMapGetter<>() {
                @Override
                public Iterable<String> keys(Map<String, String> carrier) {
                    return carrier.keySet();
                }

                @Override
                public String get(
                        Map<String, String> carrier,
                        String key
                ) {
                    return carrier.get(key);
                }
            };

    private static final TextMapSetter<Map<String, String>> SETTER =
            Map::put;

    private final OpenTelemetry openTelemetry;
    private final SdkTracerProvider tracerProvider;
    private final Tracer tracer;

    private WorkflowTracing(
            OpenTelemetry openTelemetry,
            SdkTracerProvider tracerProvider
    ) {
        this.openTelemetry = openTelemetry;
        this.tracerProvider = tracerProvider;
        this.tracer = openTelemetry.getTracer("workflow-engine");
    }

    public static WorkflowTracing create(String serviceName) {

        String endpoint = System.getenv().getOrDefault(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://localhost:4317"
        );

        OtlpGrpcSpanExporter exporter =
                OtlpGrpcSpanExporter.builder()
                        .setEndpoint(endpoint)
                        .build();

        SdkTracerProvider provider =
                SdkTracerProvider.builder()
                        .setResource(
                                Resource.getDefault().toBuilder()
                                        .put(
                                                "service.name",
                                                serviceName
                                        )
                                        .build()
                        )
                        .addSpanProcessor(
                                BatchSpanProcessor.builder(exporter).build()
                        )
                        .build();

        OpenTelemetrySdk sdk =
                OpenTelemetrySdk.builder()
                        .setTracerProvider(provider)
                        .setPropagators(
                                ContextPropagators.create(
                                        W3CTraceContextPropagator.getInstance()
                                )
                        )
                        .build();

        return new WorkflowTracing(sdk, provider);
    }

    public Context extract(
            String traceparent,
            String tracestate
    ) {
        Map<String, String> carrier = new HashMap<>();

        if (traceparent != null) {
            carrier.put("traceparent", traceparent);
        }

        if (tracestate != null) {
            carrier.put("tracestate", tracestate);
        }

        return W3CTraceContextPropagator.getInstance().extract(
                Context.root(),
                carrier,
                GETTER
        );
    }

    public Span startSpan(
            String name,
            String traceparent,
            String tracestate
    ) {
        Context parent = extract(traceparent, tracestate);

        return tracer.spanBuilder(name)
                .setParent(parent)
                .setSpanKind(SpanKind.INTERNAL)
                .startSpan();
    }

    public TraceContext contextOf(Span span) {

        Map<String, String> carrier = new HashMap<>();

        W3CTraceContextPropagator.getInstance().inject(
                Context.root().with(span),
                carrier,
                SETTER
        );

        return new TraceContext(
                carrier.get("traceparent"),
                carrier.get("tracestate")
        );
    }

    @Override
    public void close() {
        tracerProvider.close();
    }

    public record TraceContext(
            String traceparent,
            String tracestate
    ) {
    }
}