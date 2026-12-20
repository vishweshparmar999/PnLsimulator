package io.algoengine.portfolio_ledger_service;

import io.algoengine.contracts.ExecutionEvent;
import io.algoengine.contracts.PositionSnapshotEvent;
import io.algoengine.contracts.Side;
import io.algoengine.contracts.Topics;
import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class LedgerService {

  private static final BigDecimal STARTING_CASH = new BigDecimal("100000.00");
  private static final MathContext MC = MathContext.DECIMAL64;

  private final ProcessedEventRepository processedEvents;
  private final PositionRepository positions;
  private final LedgerEntryRepository ledgerEntries;
  private final KafkaTemplate<String, Object> kafkaTemplate;

  public LedgerService(
      ProcessedEventRepository processedEvents,
      PositionRepository positions,
      LedgerEntryRepository ledgerEntries,
      KafkaTemplate<String, Object> kafkaTemplate) {
    this.processedEvents = processedEvents;
    this.positions = positions;
    this.ledgerEntries = ledgerEntries;
    this.kafkaTemplate = kafkaTemplate;
  }

  @KafkaListener(
      topics = Topics.EXECUTIONS,
      groupId = "portfolio-ledger-v1",
      containerFactory = "kafkaListenerContainerFactory")
  @Transactional
  public void onExecution(ExecutionEvent exec, Acknowledgment ack) {
    if (exec.eventId() != null && processedEvents.existsById(exec.eventId())) {
      ack.acknowledge();
      return;
    }

    processedEvents.save(
        new ProcessedEventEntity(exec.eventId(), exec.correlationId(), Instant.now()));

    BigDecimal fee = exec.fee() == null ? BigDecimal.ZERO : exec.fee();
    ledgerEntries.save(
        new LedgerEntryEntity(
            exec.eventId(),
            exec.correlationId(),
            exec.executionId(),
            exec.accountId(),
            exec.symbol(),
            exec.side(),
            exec.fillQuantity(),
            exec.fillPrice(),
            fee,
            exec.eventTime()));

    PositionEntity.PositionId id =
        new PositionEntity.PositionId(exec.accountId(), exec.symbol());
    PositionEntity pos = positions
        .findById(id)
        .orElseGet(() -> new PositionEntity(exec.accountId(), exec.symbol(), STARTING_CASH));

    BigDecimal qty = exec.fillQuantity();
    BigDecimal price = exec.fillPrice();
    BigDecimal notional = qty.multiply(price);

    if (exec.side() == Side.BUY) {
      BigDecimal oldQty = pos.getNetQuantity();
      BigDecimal newQty = oldQty.add(qty);
      BigDecimal newAvg = newQty.signum() == 0
          ? BigDecimal.ZERO
          : oldQty.multiply(pos.getAvgEntryPrice()).add(notional).divide(newQty, MC);
      pos.setNetQuantity(newQty);
      pos.setAvgEntryPrice(newAvg);
      pos.setCashBalance(pos.getCashBalance().subtract(notional).subtract(fee));
    } else {
      BigDecimal newQty = pos.getNetQuantity().subtract(qty);
      BigDecimal pnlDelta = price.subtract(pos.getAvgEntryPrice()).multiply(qty).subtract(fee);
      pos.setNetQuantity(newQty);
      pos.setRealizedPnl(pos.getRealizedPnl().add(pnlDelta));
      pos.setCashBalance(pos.getCashBalance().add(notional).subtract(fee));
      if (newQty.signum() == 0) {
        pos.setAvgEntryPrice(BigDecimal.ZERO);
      }
    }
    pos.setUpdatedAt(Instant.now());
    positions.save(pos);

    PositionSnapshotEvent snapshot = new PositionSnapshotEvent(
        UUID.randomUUID().toString(),
        exec.correlationId(),
        1,
        pos.getAccountId(),
        pos.getSymbol(),
        pos.getNetQuantity(),
        pos.getAvgEntryPrice(),
        pos.getCashBalance(),
        pos.getRealizedPnl(),
        BigDecimal.ZERO,
        pos.getUpdatedAt());
    kafkaTemplate.send(Topics.POSITIONS, pos.getSymbol(), snapshot);
    ack.acknowledge();
  }

  public List<PositionEntity> listPositions() {
    return positions.findAllByOrderByAccountIdAscSymbolAsc();
  }
}