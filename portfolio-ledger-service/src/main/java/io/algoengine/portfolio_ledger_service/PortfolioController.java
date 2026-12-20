package io.algoengine.portfolio_ledger_service;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/portfolio")
public class PortfolioController {

  private final LedgerService ledgerService;

  public PortfolioController(LedgerService ledgerService) {
    this.ledgerService = ledgerService;
  }

  @GetMapping("/positions")
  public List<PositionEntity> positions() {
    return ledgerService.listPositions();
  }
}