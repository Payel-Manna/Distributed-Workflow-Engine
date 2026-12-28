package com.workflow.messaging;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.util.List;

/** Publishes persistent messages with publisher confirms. Connects lazily. */
public final class RabbitTaskReadyPublisher
        implements TaskReadyPublisher, AutoCloseable {

    private static final long CONFIRM_TIMEOUT_MILLIS = 5_000;

    private final ConnectionFactory factory = new ConnectionFactory();
    private Connection connection;
    private Channel channel;

    public RabbitTaskReadyPublisher(String uri) {
        try {
            factory.setUri(uri);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid RabbitMQ URI", exception);
        }
        factory.setAutomaticRecoveryEnabled(false);
        factory.setConnectionTimeout(5_000);
    }

    @Override
    public synchronized void publish(List<TaskReadyEvent> events)
            throws Exception {
        try {
            Channel open = channel();

            for (TaskReadyEvent event : events) {
                open.basicPublish(
                        RabbitTopology.EXCHANGE,
                        RabbitTopology.ROUTING_KEY,
                        new AMQP.BasicProperties.Builder()
                                .contentType("application/json")
                                .deliveryMode(2)
                                .messageId(event.eventId().toString())
                                .build(),
                        event.toJson()
                );
            }

            open.waitForConfirmsOrDie(CONFIRM_TIMEOUT_MILLIS);

        } catch (Exception exception) {
            // Drop the connection so the next call starts clean.
            close();
            throw exception;
        }
    }

    /** True if the broker can be reached, connecting first if necessary. */
    public synchronized boolean isReachable() {
        try {
            channel();
            return true;
        } catch (Exception exception) {
            close();
            return false;
        }
    }

    private Channel channel() throws Exception {
        if (channel == null || !channel.isOpen()) {
            close();
            connection = factory.newConnection("workflow-outbox-publisher");
            channel = connection.createChannel();
            RabbitTopology.declare(channel);
            channel.confirmSelect();
        }
        return channel;
    }

    @Override
    public synchronized void close() {
        if (connection != null) {
            try {
                connection.abort();
            } finally {
                connection = null;
                channel = null;
            }
        }
    }
}
