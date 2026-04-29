package tn.insat.sysrep.tp3;

//Centralizes RabbitMQ names and runtime knobs so the clients and replicas do not duplicate them.

final class MessagingConfig {
    static final String RABBITMQ_HOST = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");
    static final String WRITE_EXCHANGE = "replication-write-exchange";
    static final String READ_EXCHANGE = "replication-read-exchange";
    static final int REPLICA_COUNT = 3;
    static final int MAJORITY_THRESHOLD = (REPLICA_COUNT / 2) + 1;
    static final int TIMEOUT_MILLIS = Integer.parseInt(System.getenv().getOrDefault("CLIENT_TIMEOUT_MS", "10000"));

    private MessagingConfig() {
    }

    static String writeQueueName(int replicaId) {
        return "replica-" + replicaId + "-write-queue";
    }

    static String readQueueName(int replicaId) {
        return "replica-" + replicaId + "-read-queue";
    }
}
