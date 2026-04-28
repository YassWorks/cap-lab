package tn.insat.sysrep.tp3;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.TimeoutException;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;

public class Replica {

    private static final String RABBITMQ_HOST = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");
    private static final String WRITE_EXCHANGE = "replication-write-exchange";
    private static final String READ_EXCHANGE = "replication-read-exchange";

    private final int replicaId;
    private final Path dataFile;
    private final Connection connection;
    private final Channel channel;

    public Replica(int replicaId) throws IOException, TimeoutException {
        this.replicaId = replicaId;

        Path dataDir = Paths.get("/data", "replica" + replicaId);
        Files.createDirectories(dataDir);
        this.dataFile = dataDir.resolve("data.txt");
        if (!Files.exists(dataFile)) {
            Files.createFile(dataFile);
        }

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        this.connection = factory.newConnection();
        this.channel = connection.createChannel();

        channel.exchangeDeclare(WRITE_EXCHANGE, BuiltinExchangeType.FANOUT, true);
        channel.exchangeDeclare(READ_EXCHANGE, BuiltinExchangeType.FANOUT, true);

        String writeQueue = "replica-" + replicaId + "-write-queue";
        channel.queueDeclare(writeQueue, true, false, false, null);
        channel.queueBind(writeQueue, WRITE_EXCHANGE, "");

        String readQueue = "replica-" + replicaId + "-read-queue";
        channel.queueDeclare(readQueue, true, false, false, null);
        channel.queueBind(readQueue, READ_EXCHANGE, "");
    }

    public void start() throws IOException {
        startWriteConsumer();
        startReadConsumer();

        System.out.println("[Replica " + replicaId + "] Started — listening for write and read requests.");
        synchronized (this) {
            try {
                wait();
            } catch (InterruptedException ignored) {
            }
        }
    }

    private void startWriteConsumer() throws IOException {
        String queue = "replica-" + replicaId + "-write-queue";
        channel.basicConsume(queue, true, (consumerTag, delivery) -> {
            String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
            System.out.println("[Replica " + replicaId + "] WRITE received: " + msg);

            String[] parts = msg.split("\\|", 3);
            if (parts.length == 3 && "WRITE".equals(parts[0])) {
                String lineNumber = parts[1];
                String text = parts[2];
                appendLine(lineNumber, text);

                String ackMsg = "ACK|" + replicaId + "|" + lineNumber;
                String replyTo = delivery.getProperties().getReplyTo();
                if (replyTo != null) {
                    channel.basicPublish("", replyTo,
                            new AMQP.BasicProperties.Builder().correlationId(delivery.getProperties().getCorrelationId()).build(),
                            ackMsg.getBytes(StandardCharsets.UTF_8));
                }
            }
            ackWriteAndCheckQuorum(delivery);
        }, consumerTag -> {
        });
    }

    private void startReadConsumer() throws IOException {
        String queue = "replica-" + replicaId + "-read-queue";
        channel.basicConsume(queue, true, (consumerTag, delivery) -> {
            String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
            System.out.println("[Replica " + replicaId + "] READ request: " + msg);

            String replyTo = delivery.getProperties().getReplyTo();
            String corrId = delivery.getProperties().getCorrelationId();

            if ("READ_LAST".equals(msg)) {
                String lastLine = readLastLine();
                String response = "LINE|" + lastLine;
                channel.basicPublish("", replyTo,
                        new AMQP.BasicProperties.Builder().correlationId(corrId).build(),
                        response.getBytes(StandardCharsets.UTF_8));
            } else if ("READ_ALL".equals(msg)) {
                sendAllLines(replyTo, corrId);
            }
        }, consumerTag -> {
        });
    }

    private void appendLine(String lineNumber, String text) {
        try {
            String entry = lineNumber + "  " + text;
            Files.writeString(dataFile, entry + System.lineSeparator(),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
            System.out.println("[Replica " + replicaId + "] Appended: " + entry);
        } catch (IOException e) {
            System.err.println("[Replica " + replicaId + "] Error writing to file: " + e.getMessage());
        }
    }

    private String readLastLine() {
        try {
            var lines = Files.readAllLines(dataFile);
            if (lines.isEmpty()) {
                return "";
            }
            return lines.get(lines.size() - 1);
        } catch (IOException e) {
            return "";
        }
    }

    private void sendAllLines(String replyTo, String corrId) {
        try {
            var lines = Files.readAllLines(dataFile);
            for (String line : lines) {
                channel.basicPublish("", replyTo,
                        new AMQP.BasicProperties.Builder().correlationId(corrId).build(),
                        ("LINE|" + line).getBytes(StandardCharsets.UTF_8));
            }
            channel.basicPublish("", replyTo,
                    new AMQP.BasicProperties.Builder().correlationId(corrId).build(),
                    "END".getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            System.err.println("[Replica " + replicaId + "] Error sending all lines: " + e.getMessage());
        }
    }

    private void ackWriteAndCheckQuorum(Delivery delivery) {
        // Quorum-based ACK handled by ClientWriter via reply queue
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: java Replica <id>");
            System.exit(1);
        }
        int id = Integer.parseInt(args[0]);
        new Replica(id).start();
    }
}
