package io.algoengine.portfolio_ledger_service;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "processed_event")
public class ProcessedEventEntity {

  @Id
  @Column(name = "event_id", nullable = false, updatable = false)
  private String eventId;

  @Column(name = "correlation_id", nullable = false, updatable = false)
  private String correlationId;

  @Column(name = "processed_at", nullable = false, updatable = false)
  private Instant processedAt;

  protected ProcessedEventEntity() {}

  public ProcessedEventEntity(String eventId, String correlationId, Instant processedAt) {
    this.eventId = eventId;
    this.correlationId = correlationId;
    this.processedAt = processedAt;
  }
}
