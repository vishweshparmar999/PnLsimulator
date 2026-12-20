package io.algoengine.portfolio_ledger_service;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

@Entity
@Table(name = "positions")
@IdClass(PositionEntity.PositionId.class)
public class PositionEntity {

  @Id
  @Column(name = "account_id", nullable = false)
  private String accountId;

  @Id
  @Column(name = "symbol", nullable = false)
  private String symbol;

  @Column(name = "net_quantity", nullable = false, precision = 19, scale = 8)
  private BigDecimal netQuantity;

  @Column(name = "avg_entry_price", nullable = false, precision = 19, scale = 8)
  private BigDecimal avgEntryPrice;

  @Column(name = "cash_balance", nullable = false, precision = 19, scale = 8)
  private BigDecimal cashBalance;

  @Column(name = "realized_pnl", nullable = false, precision = 19, scale = 8)
  private BigDecimal realizedPnl;

  @Column(name = "updated_at", nullable = false)
  private Instant updatedAt;

  @Version
  private Long version;

  protected PositionEntity() {}

  public PositionEntity(String accountId, String symbol, BigDecimal startingCash) {
    this.accountId = accountId;
    this.symbol = symbol;
    this.netQuantity = BigDecimal.ZERO;
    this.avgEntryPrice = BigDecimal.ZERO;
    this.cashBalance = startingCash;
    this.realizedPnl = BigDecimal.ZERO;
    this.updatedAt = Instant.now();
  }

  public String getAccountId() { return accountId; }
  public String getSymbol() { return symbol; }
  public BigDecimal getNetQuantity() { return netQuantity; }
  public BigDecimal getAvgEntryPrice() { return avgEntryPrice; }
  public BigDecimal getCashBalance() { return cashBalance; }
  public BigDecimal getRealizedPnl() { return realizedPnl; }
  public Instant getUpdatedAt() { return updatedAt; }

  public void setNetQuantity(BigDecimal netQuantity) { this.netQuantity = netQuantity; }
  public void setAvgEntryPrice(BigDecimal avgEntryPrice) { this.avgEntryPrice = avgEntryPrice; }
  public void setCashBalance(BigDecimal cashBalance) { this.cashBalance = cashBalance; }
  public void setRealizedPnl(BigDecimal realizedPnl) { this.realizedPnl = realizedPnl; }
  public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }

  public static class PositionId implements Serializable {
    private String accountId;
    private String symbol;

    public PositionId() {}
    public PositionId(String accountId, String symbol) {
      this.accountId = accountId;
      this.symbol = symbol;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof PositionId that)) return false;
      return Objects.equals(accountId, that.accountId) && Objects.equals(symbol, that.symbol);
    }

    @Override
    public int hashCode() {
      return Objects.hash(accountId, symbol);
    }
  }
}