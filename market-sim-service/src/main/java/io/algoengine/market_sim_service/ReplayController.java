package io.algoengine.market_sim_service;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/sim")
public class ReplayController {

    private final TickReplayService replayService;

    public ReplayController(TickReplayService replayService) {
        this.replayService = replayService;
    }

    @PostMapping("/replay")
    public TickReplayService.ReplayResult startReplay(
            @RequestParam(required = false) String csvPath,
            @RequestParam(required = false) Long delayMs
    ) {
        return replayService.replay(csvPath, delayMs);
    }

    @GetMapping("/status")
    public TickReplayService.ReplayStatus status() {
        return replayService.status();
    }
}
