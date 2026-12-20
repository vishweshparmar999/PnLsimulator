package io.algoengine.portfolio_ledger_service;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, String> {}

interface PositionRepository
    extends JpaRepository<PositionEntity, PositionEntity.PositionId> {
  List<PositionEntity> findAllByOrderByAccountIdAscSymbolAsc();
}

interface LedgerEntryRepository extends JpaRepository<LedgerEntryEntity, Long> {}