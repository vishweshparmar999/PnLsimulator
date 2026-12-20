package io.algoengine.market_sim_service;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class SimulationModeGuard {

    private final String mode;

    public SimulationModeGuard(@Value("${algo.engine.mode:SIMULATION_ONLY}") String mode) {
        this.mode = mode;
    }

    @PostConstruct
    void verifySimulationOnly() {
        if (!"SIMULATION_ONLY".equals(mode)) {
            throw new IllegalStateException("Refusing startup: expected SIMULATION_ONLY mode but got: " + mode);
        }
    }
}
