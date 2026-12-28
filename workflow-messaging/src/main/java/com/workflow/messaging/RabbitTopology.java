package com.workflow.messaging;

import com.rabbitmq.client.Channel;

import java.io.IOException;
import java.util.Map;

/** Durable exchange and queue, with a dead-letter queue for bad messages. */
public final class RabbitTopology {

    public static final String EXCHANGE = "workflow.events";
    public static final String QUEUE = "workflow.task-ready";
    public static final String ROUTING_KEY = "task.ready";
    public static final String DEAD_LETTER_EXCHANGE = "workflow.events.dlx";
    public static final String DEAD_LETTER_QUEUE = "workflow.task-ready.dead";

    private RabbitTopology() {
    }

    public static void declare(Channel channel) throws IOException {
        channel.exchangeDeclare(DEAD_LETTER_EXCHANGE, "direct", true);
        channel.queueDeclare(DEAD_LETTER_QUEUE, true, false, false, null);
        channel.queueBind(DEAD_LETTER_QUEUE, DEAD_LETTER_EXCHANGE, ROUTING_KEY);

        channel.exchangeDeclare(EXCHANGE, "direct", true);
        channel.queueDeclare(QUEUE, true, false, false,
                Map.of("x-dead-letter-exchange", DEAD_LETTER_EXCHANGE));
        channel.queueBind(QUEUE, EXCHANGE, ROUTING_KEY);
    }
}
