package io.algoengine.market_sim_service;

import io.algoengine.contracts.TickEvent;
import io.algoengine.contracts.Topics;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class TickReplayService {

    private static final Logger log = LoggerFactory.getLogger(TickReplayService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String defaultCsvPath;
    private final long defaultDelayMs;

    private final AtomicReference<String> state = new AtomicReference<>("IDLE");
    private final AtomicInteger publishedCount = new AtomicInteger(0);
    private final AtomicReference<String> lastFile = new AtomicReference<>("none");

    public TickReplayService(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${algo.replay.default-csv-path}") String defaultCsvPath,
            @Value("${algo.replay.delay-ms:100}") long defaultDelayMs
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.defaultCsvPath = defaultCsvPath;
        this.defaultDelayMs = defaultDelayMs;
    }

    private Path resolveCsvPath(String rawPath) {
        Path candidate = Path.of(rawPath);
        if (candidate.isAbsolute() || Files.exists(candidate)) {
            return candidate;
        }
        Path parentCandidate = Path.of("..").resolve(candidate).normalize();
        if (Files.exists(parentCandidate)) {
            return parentCandidate;
        }
        Path grandParentCandidate = Path.of("../..").resolve(candidate).normalize();
        if (Files.exists(grandParentCandidate)) {
            return grandParentCandidate;
        }
        return candidate.toAbsolutePath().normalize();
    }

    public ReplayResult replay(String csvPathOverride, Long delayMsOverride) {
        String rawPath = (csvPathOverride == null || csvPathOverride.isBlank()) ? defaultCsvPath : csvPathOverride;
        Path path = resolveCsvPath(rawPath);
        long delayMs = (delayMsOverride == null || delayMsOverride < 0) ? defaultDelayMs : delayMsOverride;

        if (!Files.exists(path)) {
            state.set("FAILED");
            throw new IllegalArgumentException("Tick CSV file not found: " + path.toAbsolutePath());
        }

        state.set("RUNNING");
        lastFile.set(path.toString());
        publishedCount.set(0);

        try {
            List<String> lines = Files.readAllLines(path);
            int sent = 0;
            for (int i = 0; i < lines.size(); i++) {
                String line = lines.get(i).trim();
                if (line.isEmpty() || (i == 0 && line.toLowerCase().startsWith("timestamp,"))) {
                    continue;
                }
                String[] parts = line.split(",");
                if (parts.length < 4) {
                    throw new IllegalArgumentException("Malformed CSV row at line " + (i + 1) + ": " + line);
                }

                Instant eventTime = Instant.parse(parts[0].trim());
                String symbol = parts[1].trim();
                BigDecimal price = new BigDecimal(parts[2].trim());
                BigDecimal volume = new BigDecimal(parts[3].trim());

                TickEvent event = TickEvent.of(symbol, price, volume, eventTime);
                kafkaTemplate.send(Topics.MARKET_TICKS, symbol, event).get();
                sent++;
                publishedCount.set(sent);

                if (delayMs > 0 && i < lines.size() - 1) {
                    Thread.sleep(delayMs);
                }
            }
            state.set("COMPLETED");
            log.info("Completed replay of {} ticks from {}", sent, path);
            return new ReplayResult(state.get(), path.toString(), sent);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            state.set("INTERRUPTED");
            throw new IllegalStateException("Replay interrupted", ie);
        } catch (IOException ioe) {
            state.set("FAILED");
            throw new IllegalStateException("Failed reading CSV file: " + path, ioe);
        } catch (Exception ex) {
            state.set("FAILED");
            throw new IllegalStateException("Failed publishing tick replay", ex);
        }
    }

    public ReplayStatus status() {
        return new ReplayStatus(state.get(), lastFile.get(), publishedCount.get());
    }

    public record ReplayResult(String state, String file, int ticksPublished) {}
    public record ReplayStatus(String state, String file, int ticksPublished) {}
}
