package tn.insat.sysrep.tp3;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;

public class Replica {
    private final int replicaId;
    private final ReplicaStorage storage;
    private final Connection connection;
    private final Channel channel;

    public Replica(int replicaId) throws Exception {
        this.replicaId = replicaId;
        this.storage = new ReplicaStorage(replicaId);
        this.connection = RabbitMqSupport.newConnection();
        this.channel = connection.createChannel();

        RabbitMqSupport.declareTopology(channel);
        declareReplicaQueues();
    }

    public void start() throws IOException {
        startWriteConsumer();
        startReadConsumer();

        System.out.println("[Replica " + replicaId + "] Started with local file " + storage.dataFile());
        synchronized (this) {
            try {
                wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void declareReplicaQueues() throws IOException {
        // Auto-delete queues simulate a stopped replica missing new fanout messages.
        deleteQueueIfPresent(MessagingConfig.writeQueueName(replicaId));
        channel.queueDeclare(MessagingConfig.writeQueueName(replicaId), false, false, true, null);
        channel.queueBind(MessagingConfig.writeQueueName(replicaId), MessagingConfig.WRITE_EXCHANGE, "");

        deleteQueueIfPresent(MessagingConfig.readQueueName(replicaId));
        channel.queueDeclare(MessagingConfig.readQueueName(replicaId), false, false, true, null);
        channel.queueBind(MessagingConfig.readQueueName(replicaId), MessagingConfig.READ_EXCHANGE, "");
    }

    private void deleteQueueIfPresent(String queueName) throws IOException {
        try {
            channel.queueDelete(queueName);
        } catch (IOException e) {
            // RabbitMQ closes the channel on some declaration errors, so keep startup resilient.
            if (!channel.isOpen()) {
                throw e;
            }
        }
    }

    private void startWriteConsumer() throws IOException {
        channel.basicConsume(MessagingConfig.writeQueueName(replicaId), true, (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
            System.out.println("[Replica " + replicaId + "] WRITE received: " + message);

            try {
                Protocol.WriteCommand command = Protocol.parseWriteCommand(message);
                storage.append(command.lineNumber(), command.text());
                sendResponse(delivery.getProperties().getReplyTo(), delivery.getProperties().getCorrelationId(),
                        Protocol.ack(replicaId, command.lineNumber()));
                System.out.println("[Replica " + replicaId + "] Appended line " + command.lineNumber());
            } catch (Exception e) {
                System.err.println("[Replica " + replicaId + "] Invalid write ignored: " + e.getMessage());
            }
        }, consumerTag -> {
        });
    }

    private void startReadConsumer() throws IOException {
        channel.basicConsume(MessagingConfig.readQueueName(replicaId), true, (consumerTag, delivery) -> {
            String command = new String(delivery.getBody(), StandardCharsets.UTF_8);
            String replyTo = delivery.getProperties().getReplyTo();
            String correlationId = delivery.getProperties().getCorrelationId();
            System.out.println("[Replica " + replicaId + "] READ request: " + command);

            try {
                if (Protocol.READ_LAST.equals(command)) {
                    sendResponse(replyTo, correlationId, Protocol.line(replicaId, storage.readLastLine()));
                } else if (Protocol.READ_ALL.equals(command)) {
                    sendAllLines(replyTo, correlationId);
                } else {
                    System.err.println("[Replica " + replicaId + "] Unknown read command: " + command);
                }
            } catch (Exception e) {
                System.err.println("[Replica " + replicaId + "] Read failed: " + e.getMessage());
            }
        }, consumerTag -> {
        });
    }

    private void sendAllLines(String replyTo, String correlationId) throws IOException {
        // Lines are sent one by one as required by the assignment, followed by END for this replica.
        for (String line : storage.readAllLines()) {
            sendResponse(replyTo, correlationId, Protocol.line(replicaId, line));
        }
        sendResponse(replyTo, correlationId, Protocol.end(replicaId));
    }

    private void sendResponse(String replyTo, String correlationId, String message) throws IOException {
        if (replyTo == null || replyTo.isBlank()) {
            return;
        }
        RabbitMqSupport.publishUtf8(channel, "", replyTo,
                RabbitMqSupport.responseProperties(correlationId), message);
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: java Replica <id>");
            System.exit(1);
        }
        new Replica(Integer.parseInt(args[0])).start();
    }
}
