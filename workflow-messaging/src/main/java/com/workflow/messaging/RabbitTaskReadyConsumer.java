package com.workflow.messaging;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Turns task-ready messages into worker wake-ups. Messages are acknowledged
 * at once: losing one only delays the task until the next database poll.
 */
public final class RabbitTaskReadyConsumer implements AutoCloseable {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(RabbitTaskReadyConsumer.class);

    private final ConnectionFactory factory = new ConnectionFactory();
    private final Runnable onTaskReady;
    private final ScheduledExecutorService connector =
            Executors.newSingleThreadScheduledExecutor(task -> {
                Thread thread = new Thread(task, "rabbit-consumer-connector");
                thread.setDaemon(true);
                return thread;
            });

    private Connection connection;
    private boolean closed;

    public RabbitTaskReadyConsumer(String uri, Runnable onTaskReady) {
        this.onTaskReady = Objects.requireNonNull(onTaskReady);
        try {
            factory.setUri(uri);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid RabbitMQ URI", exception);
        }
        factory.setAutomaticRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(2_000);
        factory.setConnectionTimeout(5_000);
    }

    /** Non-blocking. Keeps retrying until the broker is reachable. */
    public void start() {
        connector.scheduleWithFixedDelay(
                this::connectIfNeeded, 0, 5, TimeUnit.SECONDS);
    }

    private synchronized void connectIfNeeded() {
        // After a successful first connect, the client recovers on its own.
        if (closed || connection != null) {
            return;
        }

        Connection opened = null;
        try {
            opened = factory.newConnection("workflow-worker");
            Channel channel = opened.createChannel();
            RabbitTopology.declare(channel);
            channel.basicQos(50);
            channel.basicConsume(
                    RabbitTopology.QUEUE,
                    false,
                    (tag, delivery) -> handle(
                            channel,
                            delivery.getEnvelope().getDeliveryTag(),
                            delivery.getBody()),
                    tag -> LOGGER.warn("RabbitMQ cancelled consumer {}", tag)
            );
            connection = opened;
            LOGGER.info("Consuming from queue {}", RabbitTopology.QUEUE);

        } catch (Exception exception) {
            LOGGER.warn("RabbitMQ unavailable, polling only: {}",
                    exception.toString());
            if (opened != null) {
                opened.abort();
            }
        }
    }

    private void handle(Channel channel, long deliveryTag, byte[] body)
            throws IOException {
        try {
            TaskReadyEvent.fromJson(body);
        } catch (IllegalArgumentException exception) {
            LOGGER.warn("Dead-lettering malformed task event", exception);
            channel.basicReject(deliveryTag, false);
            return;
        }

        onTaskReady.run();
        channel.basicAck(deliveryTag, false);
    }

    @Override
    public synchronized void close() {
        closed = true;
        connector.shutdownNow();
        if (connection != null) {
            connection.abort();
            connection = null;
        }
    }
}
