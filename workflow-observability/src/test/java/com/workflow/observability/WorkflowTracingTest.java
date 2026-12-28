package com.workflow.observability;

import io.opentelemetry.api.trace.Span;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowTracingTest {

    private static final String TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String PARENT_SPAN_ID = "00f067aa0ba902b7";
    private static final String TRACEPARENT =
            "00-" + TRACE_ID + "-" + PARENT_SPAN_ID + "-01";

    @Test
    void childSpanKeepsTraceIdAndGetsNewSpanId() {
        try (WorkflowTracing tracing = WorkflowTracing.create("test")) {
            Span span = tracing.startSpan("child", TRACEPARENT, null);
            try {
                String injected = tracing.contextOf(span).traceparent();

                assertEquals(TRACE_ID, span.getSpanContext().getTraceId());
                assertNotEquals(PARENT_SPAN_ID,
                        span.getSpanContext().getSpanId());
                assertTrue(injected.startsWith("00-" + TRACE_ID + "-"));
            } finally {
                span.end();
            }
        }
    }

    @Test
    void invalidTraceparentStartsNewTrace() {
        try (WorkflowTracing tracing = WorkflowTracing.create("test")) {
            Span span = tracing.startSpan("root", "not-a-traceparent", null);
            try {
                assertTrue(span.getSpanContext().isValid());
                assertNotEquals(TRACE_ID, span.getSpanContext().getTraceId());
            } finally {
                span.end();
            }
        }
    }
}
