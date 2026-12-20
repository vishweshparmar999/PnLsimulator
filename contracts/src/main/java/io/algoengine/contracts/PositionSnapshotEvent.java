package io.algoengine.contracts;

import java.math.BigDecimal;
import java.time.Instant;

public record PositionSnapshotEvent(
        String eventId,
        String correlationId,
        int schemaVersion,
        String accountId,
        String symbol,
        BigDecimal netQuantity,
        BigDecimal avgEntryPrice,
        BigDecimal cashBalance,
        BigDecimal realizedPnl,
        BigDecimal unrealizedPnl,
        Instant updatedAt
) {}
