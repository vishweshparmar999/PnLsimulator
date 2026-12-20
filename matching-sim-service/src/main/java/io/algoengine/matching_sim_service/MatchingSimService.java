package io.algoengine.matching_sim_service;

import io.algoengine.contracts.ExecutionEvent;
import io.algoengine.contracts.OrderDecisionEvent;
import io.algoengine.contracts.OrderStatus;
import io.algoengine.contracts.Side;
import io.algoengine.contracts.Topics;
import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class MatchingSimService {

  private static final MathContext MC = MathContext.DECIMAL64;

  private final KafkaTemplate<String, Object> kafkaTemplate;
  private final BigDecimal defaultFee;
  private final BigDecimal slippageBps;
  private final Set<String> seenDecisionIds = ConcurrentHashMap.newKeySet();

  public MatchingSimService(
      KafkaTemplate<String, Object> kafkaTemplate,
      @Value("${matching.default-fee:1.50}") BigDecimal defaultFee,
      @Value("${matching.slippage-bps:2}") BigDecimal slippageBps) {
    this.kafkaTemplate = kafkaTemplate;
    this.defaultFee = defaultFee;
    this.slippageBps = slippageBps;
  }

  @KafkaListener(
      topics = Topics.ORDERS_APPROVED,
      groupId = "matching-sim-v1",
      containerFactory = "kafkaListenerContainerFactory")
  public void onApprovedOrder(OrderDecisionEvent decision, Acknowledgment ack) {
    if (!decision.approved()) {
      ack.acknowledge();
      return;
    }
    if (decision.eventId() != null && !seenDecisionIds.add(decision.eventId())) {
      ack.acknowledge();
      return;
    }

    BigDecimal basePrice = decision.limitPrice() == null ? BigDecimal.ZERO : decision.limitPrice();
    BigDecimal slipFactor = slippageBps.divide(new BigDecimal("10000"), MC);
    BigDecimal slippageAmount = basePrice.multiply(slipFactor, MC);
    BigDecimal fillPrice = decision.side() == Side.BUY
        ? basePrice.add(slippageAmount)
        : basePrice.subtract(slippageAmount);

    ExecutionEvent exec = new ExecutionEvent(
        UUID.randomUUID().toString(),
        decision.correlationId(),
        1,
        "fill-" + UUID.randomUUID().toString().substring(0, 8),
        decision.orderId(),
        decision.accountId(),
        decision.symbol(),
        decision.side(),
        OrderStatus.FILLED,
        decision.quantity(),
        fillPrice,
        defaultFee,
        slippageAmount,
        Instant.now());

    kafkaTemplate.send(Topics.EXECUTIONS, decision.symbol(), exec);
    ack.acknowledge();
  }
}