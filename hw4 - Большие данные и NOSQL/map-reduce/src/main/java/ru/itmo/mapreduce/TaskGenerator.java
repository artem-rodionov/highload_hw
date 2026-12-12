package ru.itmo.mapreduce;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Stream;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;

public class TaskGenerator {
    private static final long MAX_USER_ID = 100000;
    private static final long MAX_AMOUNT = 1000;
    private static final long ROW_COUNT = 2500000;

    enum Types {
      CLICK, PURCHASE, ADD
    }

    static void main() {
        String fileName = "events.csv";

        List<String> types = Stream.of(Types.values())
                .map(Types::name)
                .toList();

        try (BufferedWriter writer = Files.newBufferedWriter(Paths.get(fileName));
             CSVPrinter printer = new CSVPrinter(writer, CSVFormat.DEFAULT)
        ) {
            for (int i = 0; i < ROW_COUNT; i++) {
                String eventId = UUID.randomUUID().toString();
                Instant producedAt = Instant.now();
                long userId = ThreadLocalRandom.current().nextLong(MAX_USER_ID);
                long amount = ThreadLocalRandom.current().nextLong(MAX_AMOUNT);
                String type = types.get(ThreadLocalRandom.current().nextInt(types.size()));

                printer.printRecord(eventId, userId, type, producedAt, amount);
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
