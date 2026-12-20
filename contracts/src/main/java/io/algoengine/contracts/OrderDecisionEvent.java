package io.algoengine.contracts;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderDecisionEvent(
        String eventId,
        String correlationId,
        int schemaVersion,
        String orderId,
        String strategyId,
        String accountId,
        String symbol,
        Side side,
        OrderType orderType,
        BigDecimal quantity,
        BigDecimal limitPrice,
        boolean approved,
        String reason,
        Instant eventTime
) {}
