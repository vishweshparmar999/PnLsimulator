package io.algoengine.contracts;

import java.math.BigDecimal;
import java.time.Instant;

public record BarClosedEvent(
        String eventId,
        String correlationId,
        int schemaVersion,
        String symbol,
        String timeframe,
        BigDecimal open,
        BigDecimal high,
        BigDecimal low,
        BigDecimal close,
        BigDecimal volume,
        Instant windowStart,
        Instant windowEnd
) {}
