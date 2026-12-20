package io.algoengine.bar_aggregator_service;

import io.algoengine.contracts.BarClosedEvent;
import io.algoengine.contracts.TickEvent;
import io.algoengine.contracts.Topics;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class BarAggregatorService {

  private static final String TIMEFRAME = "1m";
  private static final int MAX_SEEN_IDS = 100_000;

  private final KafkaTemplate<String, Object> kafkaTemplate;
  private final Set<String> seenEventIds = Collections.newSetFromMap(
      new LinkedHashMap<>(1024, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
          return size() > MAX_SEEN_IDS;
        }
      });
  private final Map<BarKey, OpenBar> openBars = new ConcurrentHashMap<>();

  public BarAggregatorService(KafkaTemplate<String, Object> kafkaTemplate) {
    this.kafkaTemplate = kafkaTemplate;
  }

  @KafkaListener(topics = Topics.MARKET_TICKS, groupId = "bar-aggregator-v1",containerFactory = "kafkaListenerContainerFactory")
  public void onTick(TickEvent tick, Acknowledgment ack) {
    if (tick.eventId() != null && !seenEventIds.add(tick.eventId())) {
      ack.acknowledge();
      return;
    }

    Instant windowStart = tick.eventTime().truncatedTo(ChronoUnit.MINUTES);
    Instant windowEnd = windowStart.plus(1, ChronoUnit.MINUTES);
    BarKey key = new BarKey(tick.symbol(), windowStart);

    openBars.compute(key, (k, existing) -> {
      if (existing == null) {
        return new OpenBar(
            tick.symbol(),
            windowStart,
            windowEnd,
            tick.correlationId(),
            tick.price(),
            tick.price(),
            tick.price(),
            tick.price(),
            tick.volume());
      }
      return existing.addTick(tick);
    });

    ack.acknowledge();
  }

  public int flushAllBars() {
    int count = 0;
    for (Map.Entry<BarKey, OpenBar> entry : openBars.entrySet()) {
      if (openBars.remove(entry.getKey(), entry.getValue())) {
        BarClosedEvent event = entry.getValue().toClosedEvent();
        kafkaTemplate.send(Topics.MARKET_BARS, event.symbol(), event);
        count++;
      }
    }
    kafkaTemplate.flush();
    return count;
  }

  private record BarKey(String symbol, Instant windowStart) {}

  private record OpenBar(
      String symbol,
      Instant windowStart,
      Instant windowEnd,
      String correlationId,
      BigDecimal open,
      BigDecimal high,
      BigDecimal low,
      BigDecimal close,
      BigDecimal volume) {

    OpenBar addTick(TickEvent tick) {
      return new OpenBar(
          symbol,
          windowStart,
          windowEnd,
          correlationId,
          open,
          high.max(tick.price()),
          low.min(tick.price()),
          tick.price(),
          volume.add(tick.volume()));
    }

    BarClosedEvent toClosedEvent() {
      return new BarClosedEvent(
          UUID.randomUUID().toString(),
          correlationId,
          1,
          symbol,
          TIMEFRAME,
          open,
          high,
          low,
          close,
          volume,
          windowStart,
          windowEnd);
    }
  }
}