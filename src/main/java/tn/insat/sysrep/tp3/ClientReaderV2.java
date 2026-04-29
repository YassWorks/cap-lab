package tn.insat.sysrep.tp3;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.GetResponse;

/**
 * ClientReaderV2 reads the full file from replicas and displays only majority-approved lines.
 * This is the availability/consistency compromise requested in question 7.
 */
public class ClientReaderV2 {

    public static void main(String[] args) throws Exception {
        try (Connection connection = RabbitMqSupport.newConnection(); Channel channel = connection.createChannel()) {
            RabbitMqSupport.declareTopology(channel);

            // This temporary queue receives the full-file responses from all replicas.
            // It is exclusive to this client run and is deleted automatically by RabbitMQ.
            String replyQueue = RabbitMqSupport.declareReplyQueue(channel);
            String correlationId = RabbitMqSupport.newCorrelationId();
            AMQP.BasicProperties props = RabbitMqSupport.requestProperties(replyQueue, correlationId);

            // READ_ALL is broadcast to every live replica. Each replica answers with
            // several LINE messages followed by one END message that carries its id.
            RabbitMqSupport.publishUtf8(channel, MessagingConfig.READ_EXCHANGE, "", props, Protocol.READ_ALL);
            System.out.println("Sent: " + Protocol.READ_ALL + " (majority voting mode)");

            Map<Integer, List<String>> linesByReplica = collectReplicaFiles(channel, replyQueue, correlationId);
            printReplicaFiles(linesByReplica);
            printMajorityFile(linesByReplica);
        }
    }

    private static Map<Integer, List<String>> collectReplicaFiles(Channel channel, String replyQueue,
            String correlationId) throws Exception {
        Map<Integer, List<String>> linesByReplica = new LinkedHashMap<>();
        Set<Integer> completedReplicas = new HashSet<>();
        long deadline = System.currentTimeMillis() + MessagingConfig.TIMEOUT_MILLIS;

        while (completedReplicas.size() < MessagingConfig.REPLICA_COUNT && System.currentTimeMillis() < deadline) {
            // Replies from different replicas can arrive interleaved. Because every
            // LINE contains the replica id, we can group each line under its source.
            GetResponse response = channel.basicGet(replyQueue, true);
            if (response == null) {
                Thread.sleep(100);
                continue;
            }

            // Keep only messages produced for the current READ_ALL request.
            if (!correlationId.equals(response.getProps().getCorrelationId())) {
                continue;
            }

            String message = new String(response.getBody(), StandardCharsets.UTF_8);
            Integer endedReplica = Protocol.parseEndReplicaId(message);
            if (endedReplica != null) {
                // END means this replica has finished sending its complete file.
                // If a replica is down, its END never arrives and the timeout stops the wait.
                completedReplicas.add(endedReplica);
                linesByReplica.putIfAbsent(endedReplica, new ArrayList<>());
            } else if (message.startsWith(Protocol.LINE + "|")) {
                Protocol.ReplicaLine replicaLine = Protocol.parseLine(message);
                linesByReplica.computeIfAbsent(replicaLine.replicaId(), ignored -> new ArrayList<>()).add(replicaLine.line());
            }
        }
        return linesByReplica;
    }

    private static void printReplicaFiles(Map<Integer, List<String>> linesByReplica) {
        System.out.println("\n--- Files received from replicas (" + linesByReplica.size() + "/"
                + MessagingConfig.REPLICA_COUNT + ") ---");
        for (int replicaId = 1; replicaId <= MessagingConfig.REPLICA_COUNT; replicaId++) {
            List<String> lines = linesByReplica.getOrDefault(replicaId, List.of());
            System.out.println("Replica " + replicaId + " (" + lines.size() + " lines):");
            for (String line : lines) {
                System.out.println("  " + line);
            }
        }
    }

    private static void printMajorityFile(Map<Integer, List<String>> linesByReplica) {
        Map<String, Integer> votesByLine = countVotesByLine(linesByReplica);

        // A line is considered valid if it appears in at least 2 replicas out of 3.
        // Sorting by the numeric prefix keeps the reconstructed file readable.
        List<String> consensusLines = votesByLine.entrySet().stream()
                .filter(entry -> entry.getValue() >= MessagingConfig.MAJORITY_THRESHOLD)
                .map(Map.Entry::getKey)
                .sorted(Comparator.comparingInt(ClientReaderV2::lineNumberOrMax))
                .toList();

        System.out.println("\n--- Majority result (at least " + MessagingConfig.MAJORITY_THRESHOLD + "/"
                + MessagingConfig.REPLICA_COUNT + " replicas) ---");
        if (consensusLines.isEmpty()) {
            System.out.println("No line reached majority consensus.");
            return;
        }

        for (String line : consensusLines) {
            System.out.println("[" + votesByLine.get(line) + "/" + MessagingConfig.REPLICA_COUNT + "] " + line);
        }
    }

    private static Map<String, Integer> countVotesByLine(Map<Integer, List<String>> linesByReplica) {
        Map<String, Integer> votesByLine = new HashMap<>();
        for (List<String> replicaLines : linesByReplica.values()) {
            // A duplicated line inside the same file counts once for majority voting.
            // Majority is about how many replicas contain the line, not how many times
            // the same replica repeated it.
            for (String line : new HashSet<>(replicaLines)) {
                votesByLine.merge(line, 1, Integer::sum);
            }
        }
        return votesByLine;
    }

    private static int lineNumberOrMax(String line) {
        // TP lines start with their line number. If a malformed line appears,
        // put it at the end instead of crashing the reader.
        String[] parts = line.trim().split("\\s+", 2);
        try {
            return Integer.parseInt(parts[0]);
        } catch (NumberFormatException e) {
            return Integer.MAX_VALUE;
        }
    }
}
