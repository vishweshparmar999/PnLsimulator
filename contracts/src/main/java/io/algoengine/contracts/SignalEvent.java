package io.algoengine.contracts;

import java.math.BigDecimal;
import java.time.Instant;

public record SignalEvent(
        String eventId,
        String correlationId,
        int schemaVersion,
        String strategyId,
        String accountId,
        String symbol,
        Side side,
        OrderType orderType,
        BigDecimal quantity,
        BigDecimal limitPrice,
        String reason,
        Instant eventTime
) {}
