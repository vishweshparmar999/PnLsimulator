package io.algoengine.contracts;

import java.math.BigDecimal;
import java.time.Instant;

public record ExecutionEvent(
        String eventId,
        String correlationId,
        int schemaVersion,
        String executionId,
        String orderId,
        String accountId,
        String symbol,
        Side side,
        OrderStatus status,
        BigDecimal fillQuantity,
        BigDecimal fillPrice,
        BigDecimal fee,
        BigDecimal slippage,
        Instant eventTime
) {}
