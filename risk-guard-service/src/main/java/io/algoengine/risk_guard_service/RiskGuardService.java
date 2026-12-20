package io.algoengine.risk_guard_service;

import io.algoengine.contracts.OrderDecisionEvent;
import io.algoengine.contracts.SignalEvent;
import io.algoengine.contracts.Topics;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@Service
@RestController
@RequestMapping("/api/risk")
public class RiskGuardService {

  private final KafkaTemplate<String, Object> kafkaTemplate;
  private final AtomicReference<BigDecimal> maxOrderNotional;
  private final AtomicBoolean killSwitch;
  private final Set<String> seenEventIds = ConcurrentHashMap.newKeySet();

  public RiskGuardService(
      KafkaTemplate<String, Object> kafkaTemplate,
      @Value("${risk.max-order-notional:25000}") BigDecimal maxOrderNotional,
      @Value("${risk.kill-switch:false}") boolean killSwitch) {
    this.kafkaTemplate = kafkaTemplate;
    this.maxOrderNotional = new AtomicReference<>(maxOrderNotional);
    this.killSwitch = new AtomicBoolean(killSwitch);
  }

  @KafkaListener(
      topics = Topics.SIGNALS,
      groupId = "risk-guard-v1",
      containerFactory = "kafkaListenerContainerFactory")
  public void onSignal(SignalEvent signal, Acknowledgment ack) {
    if (signal.eventId() != null && !seenEventIds.add(signal.eventId())) {
      ack.acknowledge();
      return;
    }

    BigDecimal qty = signal.quantity() == null ? BigDecimal.ZERO : signal.quantity();
    BigDecimal price = signal.limitPrice() == null ? BigDecimal.ZERO : signal.limitPrice();
    BigDecimal notional = qty.multiply(price);

    boolean approved = true;
    String reason = "APPROVED";

    if (killSwitch.get()) {
      approved = false;
      reason = "KILL_SWITCH_ACTIVE";
    } else if (qty.signum() <= 0 || price.signum() <= 0) {
      approved = false;
      reason = "INVALID_QTY_OR_PRICE";
    } else if (notional.compareTo(maxOrderNotional.get()) > 0) {
      approved = false;
      reason = "MAX_NOTIONAL_EXCEEDED:" + notional.toPlainString();
    }

    OrderDecisionEvent decision = new OrderDecisionEvent(
        UUID.randomUUID().toString(),
        signal.correlationId(),
        1,
        "ord-" + UUID.randomUUID().toString().substring(0, 8),
        signal.strategyId(),
        signal.accountId(),
        signal.symbol(),
        signal.side(),
        signal.orderType(),
        signal.quantity(),
        signal.limitPrice(),
        approved,
        reason,
        Instant.now());

    String targetTopic = approved ? Topics.ORDERS_APPROVED : Topics.ORDERS_REJECTED;
    kafkaTemplate.send(targetTopic, signal.symbol(), decision);
    ack.acknowledge();
  }

  @PostMapping("/kill-switch")
  public Map<String, Object> setKillSwitch(@RequestParam boolean enabled) {
    killSwitch.set(enabled);
    return config();
  }

  @GetMapping("/config")
  public Map<String, Object> config() {
    return Map.of(
        "killSwitch", killSwitch.get(),
        "maxOrderNotional", maxOrderNotional.get());
  }
}