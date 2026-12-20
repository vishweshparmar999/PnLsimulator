package io.algoengine.portfolio_ledger_service;

import io.algoengine.contracts.Side;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "ledger_entries")
public class LedgerEntryEntity {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  private Long id;

  @Column(name = "event_id", nullable = false, unique = true)
  private String eventId;

  @Column(name = "correlation_id", nullable = false)
  private String correlationId;

  @Column(name = "execution_id", nullable = false)
  private String executionId;

  @Column(name = "account_id", nullable = false)
  private String accountId;

  @Column(name = "symbol", nullable = false)
  private String symbol;

  @Enumerated(EnumType.STRING)
  @Column(name = "side", nullable = false)
  private Side side;

  @Column(name = "fill_quantity", nullable = false, precision = 19, scale = 8)
  private BigDecimal fillQuantity;

  @Column(name = "fill_price", nullable = false, precision = 19, scale = 8)
  private BigDecimal fillPrice;

  @Column(name = "fee", nullable = false, precision = 19, scale = 8)
  private BigDecimal fee;

  @Column(name = "created_at", nullable = false)
  private Instant createdAt;

  protected LedgerEntryEntity() {}

  public LedgerEntryEntity(
      String eventId,
      String correlationId,
      String executionId,
      String accountId,
      String symbol,
      Side side,
      BigDecimal fillQuantity,
      BigDecimal fillPrice,
      BigDecimal fee,
      Instant createdAt) {
    this.eventId = eventId;
    this.correlationId = correlationId;
    this.executionId = executionId;
    this.accountId = accountId;
    this.symbol = symbol;
    this.side = side;
    this.fillQuantity = fillQuantity;
    this.fillPrice = fillPrice;
    this.fee = fee;
    this.createdAt = createdAt;
  }
}