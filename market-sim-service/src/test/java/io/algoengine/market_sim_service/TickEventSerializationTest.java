package io.algoengine.market_sim_service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.algoengine.contracts.TickEvent;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JsonSerializer;

class TickEventSerializationTest {

  @Test
  @SuppressWarnings("deprecation")
  void shouldSerializeTickEventWithIsoInstantAndExactPrice() throws Exception {
    ObjectMapper mapper = new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    JsonSerializer<Object> serializer = new JsonSerializer<>(mapper);
    serializer.setAddTypeInfo(false);

    String eventId = "387d6b57-50c3-4809-a346-e60469194fd4";
    Instant eventTime = Instant.parse("2026-12-17T09:30:00Z");

    TickEvent event = new TickEvent(
        eventId,
        eventId,
        1,
        "SIMABC",
        new BigDecimal("100.00"),
        new BigDecimal("500"),
        eventTime
    );

    byte[] bytes = serializer.serialize("sim.market.ticks.v1", event);
    String json = new String(bytes, StandardCharsets.UTF_8);
    JsonNode tree = mapper.readTree(json);

    assertEquals("SIMABC", tree.get("symbol").asText());
    assertEquals("2026-12-17T09:30:00Z", tree.get("eventTime").asText());
    assertEquals(1, tree.get("schemaVersion").asInt());
    assertTrue(new BigDecimal(tree.get("price").asText()).compareTo(new BigDecimal("100.00")) == 0);
    assertTrue(new BigDecimal(tree.get("volume").asText()).compareTo(new BigDecimal("500")) == 0);
  }
}