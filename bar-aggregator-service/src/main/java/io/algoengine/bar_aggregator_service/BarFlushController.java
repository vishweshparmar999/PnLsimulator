package io.algoengine.bar_aggregator_service;

import java.util.Map;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/bars")
public class BarFlushController {

  private final BarAggregatorService service;

  public BarFlushController(BarAggregatorService service) {
    this.service = service;
  }

  @PostMapping("/flush")
  public Map<String, Integer> flush() {
    return Map.of("barsPublished", service.flushAllBars());
  }
}