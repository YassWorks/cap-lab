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
        // The same class is used for all replicas. The id decides which queues
        // and which local data file this process owns.
        this.replicaId = replicaId;
        this.storage = new ReplicaStorage(replicaId);
        this.connection = RabbitMqSupport.newConnection();
        this.channel = connection.createChannel();

        RabbitMqSupport.declareTopology(channel);
        declareReplicaQueues();
    }

    public void start() throws IOException {
        // A replica listens to two independent flows:
        // write requests update the local file, read requests query it.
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
        // This is important for the TP failure scenario: when Replica 2 is stopped,
        // writes made during the outage should not be replayed automatically.
        deleteQueueIfPresent(MessagingConfig.writeQueueName(replicaId));
        channel.queueDeclare(MessagingConfig.writeQueueName(replicaId), false, false, true, null);
        channel.queueBind(MessagingConfig.writeQueueName(replicaId), MessagingConfig.WRITE_EXCHANGE, "");

        // Each replica has its own read queue bound to the read fanout exchange.
        // The client still sends only one message; RabbitMQ duplicates it to all queues.
        deleteQueueIfPresent(MessagingConfig.readQueueName(replicaId));
        channel.queueDeclare(MessagingConfig.readQueueName(replicaId), false, false, true, null);
        channel.queueBind(MessagingConfig.readQueueName(replicaId), MessagingConfig.READ_EXCHANGE, "");
    }

    private void deleteQueueIfPresent(String queueName) throws IOException {
        try {
            // Deleting first avoids RabbitMQ declaration conflicts if an older run
            // created the same queue name with different durability settings.
            channel.queueDelete(queueName);
        } catch (IOException e) {
            // RabbitMQ closes the channel on some declaration errors, so keep startup resilient.
            if (!channel.isOpen()) {
                throw e;
            }
        }
    }

    private void startWriteConsumer() throws IOException {
        // autoAck=true keeps the TP prototype simple: once a message reaches a live
        // replica process, RabbitMQ considers it delivered.
        channel.basicConsume(MessagingConfig.writeQueueName(replicaId), true, (consumerTag, delivery) -> {
            String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
            System.out.println("[Replica " + replicaId + "] WRITE received: " + message);

            try {
                Protocol.WriteCommand command = Protocol.parseWriteCommand(message);
                storage.append(command.lineNumber(), command.text());

                // The writer waits on its temporary reply queue. Sending an ACK
                // makes it possible to report whether all replicas accepted the write.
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
        // Read requests also use fanout. Every live replica receives the same
        // command but answers with its own local file content.
        channel.basicConsume(MessagingConfig.readQueueName(replicaId), true, (consumerTag, delivery) -> {
            String command = new String(delivery.getBody(), StandardCharsets.UTF_8);
            String replyTo = delivery.getProperties().getReplyTo();
            String correlationId = delivery.getProperties().getCorrelationId();
            System.out.println("[Replica " + replicaId + "] READ request: " + command);

            try {
                if (Protocol.READ_LAST.equals(command)) {
                    // Old reader behavior: answer with only the last local line.
                    sendResponse(replyTo, correlationId, Protocol.line(replicaId, storage.readLastLine()));
                } else if (Protocol.READ_ALL.equals(command)) {
                    // New reader behavior: stream the whole local file line by line.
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
            // Some messages may not ask for a reply. In that case the replica only
            // performs the local operation and skips the response.
            return;
        }

        // The default exchange routes directly to the reply queue by its name.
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
