package tn.insat.sysrep.tp3;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;

/*
Encapsulates local replica file access so message-handling code stays focused on RabbitMQ.
One ReplicaStorage instance corresponds to one replica directory and one data.txt file.
 */
final class ReplicaStorage {
    private final int replicaId;
    private final Path dataFile;

    ReplicaStorage(int replicaId) throws IOException {
        this.replicaId = replicaId;

        // data folder is easier and does not require administrator permissions.
        String defaultRoot = System.getProperty("os.name", "").toLowerCase().contains("win") ? "data" : "/data";
        Path dataRoot = Paths.get(System.getenv().getOrDefault("DATA_ROOT", defaultRoot));
        Path dataDir = dataRoot.resolve("replica" + replicaId);

        // Ensure the replica directory and data file exist before messages arrive.
        Files.createDirectories(dataDir);
        this.dataFile = dataDir.resolve("data.txt");
        if (!Files.exists(dataFile)) {
            Files.createFile(dataFile);
        }
    }

    synchronized void append(String lineNumber, String text) throws IOException {
        // synchronized prevents concurrent read/write handlers in the same replica
        // from accessing the file at the exact same time.
        String entry = lineNumber + " " + text;
        Files.writeString(dataFile, entry + System.lineSeparator(),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
    }

    synchronized String readLastLine() throws IOException {
        // The file is small in this TP, so reading all lines keeps the implementation simple.
        List<String> lines = readAllLines();
        return lines.isEmpty() ? "" : lines.get(lines.size() - 1);
    }

    synchronized List<String> readAllLines() throws IOException {
        // Returns the full local copy of this replica for ClientReaderV2.
        return Files.readAllLines(dataFile);
    }

    Path dataFile() {
        // Used only for startup logs, to make it visible which file this replica owns.
        return dataFile;
    }

    int replicaId() {
        // Exposes the id if future storage logs or diagnostics need it.
        return replicaId;
    }
}
