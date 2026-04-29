package tn.insat.sysrep.tp3;

/**
 * Defines the small text protocol exchanged through RabbitMQ.
 * Keeping it in one place avoids incompatible message formats between processes.
 */
final class Protocol {
    static final String WRITE = "WRITE";
    static final String READ_LAST = "READ_LAST";
    static final String READ_ALL = "READ_ALL";
    static final String ACK = "ACK";
    static final String LINE = "LINE";
    static final String END = "END";
    private static final String SEP = "|";

    private Protocol() {}

    static String writeCommand(String lineNumber, String text) {
        return WRITE + SEP + lineNumber + SEP + text;
    }

    static WriteCommand parseWriteCommand(String message) {
        String[] parts = message.split("\\|", 3);
        if (parts.length != 3 || !WRITE.equals(parts[0])) {
            throw new IllegalArgumentException("Invalid WRITE message: " + message);
        }
        return new WriteCommand(parts[1], parts[2]);
    }

    static String ack(int replicaId, String lineNumber) {
        return ACK + SEP + replicaId + SEP + lineNumber;
    }

    static String line(int replicaId, String line) {
        return LINE + SEP + replicaId + SEP + line;
    }

    static String end(int replicaId) {
        return END + SEP + replicaId;
    }

    static ReplicaLine parseLine(String message) {
        String[] parts = message.split("\\|", 3);
        if (parts.length != 3 || !LINE.equals(parts[0])) {
            throw new IllegalArgumentException("Invalid LINE message: " + message);
        }
        return new ReplicaLine(Integer.parseInt(parts[1]), parts[2]);
    }

    static Integer parseEndReplicaId(String message) {
        String[] parts = message.split("\\|", 2);
        if (parts.length == 2 && END.equals(parts[0])) {
            return Integer.parseInt(parts[1]);
        }
        return null;
    }

    record WriteCommand(String lineNumber, String text) {
    }

    record ReplicaLine(int replicaId, String line) {
    }
}
