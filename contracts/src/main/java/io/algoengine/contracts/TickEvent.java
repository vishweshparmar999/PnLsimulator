package io.algoengine.contracts;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record TickEvent(
        String eventId,
        String correlationId,
        int schemaVersion,
        String symbol,
        BigDecimal price,
        BigDecimal volume,
        Instant eventTime
) {
    public static TickEvent of(String symbol, BigDecimal price, BigDecimal volume, Instant eventTime) {
        String id = UUID.randomUUID().toString();
        return new TickEvent(id, id, 1, symbol, price, volume, eventTime);
    }
}
