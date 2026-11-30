package io.flowcontrol.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class SimulatedProviderTest {

    // 20 ms on average, never fails, never declines, and plenty of workers so nothing waits
    private final SimulatedProvider provider = new SimulatedProvider("sim", Duration.ofMillis(20), 0, 0, new CapacityGate(100, 0, Duration.ZERO));

    @AfterEach
    void close() {
        provider.close();
    }

    // A healthy provider answers in about its mean latency
    @Test
    void healthyLatencyIsAboutTheMean() throws Exception {
        double average = averageLatencyMillis(40);

        assertTrue(average > 12 && average < 45, "about 20 ms (plus scheduling overhead), was " + average);
    }

    // Degraded 5x, the same provider takes about five times as long
    @Test
    void degradedLatencyIsSlower() throws Exception {
        provider.degrade(5, 0);

        double average = averageLatencyMillis(40);
        assertTrue(average > 70 && average < 180, "about 100 ms (plus scheduling overhead), was " + average);
    }

    // A failure rate of 1 fails every charge, and recovering brings back the original behaviour
    @Test
    void failuresCanBeInjectedAndRemoved() throws Exception {
        provider.degrade(1, 1.0);
        assertEquals(List.of(ChargeOutcome.FAILED, ChargeOutcome.FAILED, ChargeOutcome.FAILED), outcomes(3));

        provider.recover();
        assertEquals(List.of(ChargeOutcome.APPROVED, ChargeOutcome.APPROVED, ChargeOutcome.APPROVED), outcomes(3));
        assertEquals(new SimulatedProvider.Condition(1, 0), provider.condition());
    }

    // A slower provider gets through fewer charges with the same workers: Little's law, capacity = workers / latency
    @Test
    void slowdownCutsCapacity() throws Exception {
        try (SimulatedProvider small = new SimulatedProvider("small", Duration.ofMillis(20), 0, 0, new CapacityGate(2, 0, Duration.ZERO))) {
            small.degrade(5, 0);

            // 2 workers at ~100 ms each can't take 10 charges at once; the rest are turned away
            List<Future<ChargeResult>> calls = new ArrayList<>();
            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < 10; i++) {
                    calls.add(executor.submit(() -> small.charge(UUID.randomUUID().toString(), 1_000, Duration.ofSeconds(2))));
                }
            }
            long rejected = 0;
            for (Future<ChargeResult> call : calls) {
                if (call.get().outcome() == ChargeOutcome.REJECTED) rejected++;
            }
            assertEquals(8, rejected);
        }
    }

    // A condition that makes no sense is refused
    @Test
    void rejectsImpossibleConditions() {
        assertThrows(IllegalArgumentException.class, () -> provider.degrade(0, 0));
        assertThrows(IllegalArgumentException.class, () -> provider.degrade(1, 1.5));
        assertThrows(IllegalArgumentException.class, () -> provider.degrade(1, -0.1));
    }

    // Average latency of `count` charges sent at once (all get a worker, so this is pure service time)
    private double averageLatencyMillis(int count) throws Exception {
        List<Future<ChargeResult>> calls = new ArrayList<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                calls.add(executor.submit(() -> provider.charge(UUID.randomUUID().toString(), 1_000, Duration.ofSeconds(2))));
            }
        }
        double total = 0;
        for (Future<ChargeResult> call : calls) total += call.get().latency().toNanos() / 1e6;
        return total / count;
    }

    private List<ChargeOutcome> outcomes(int count) throws InterruptedException {
        List<ChargeOutcome> outcomes = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            outcomes.add(provider.charge(UUID.randomUUID().toString(), 1_000, Duration.ofSeconds(2)).outcome());
        }
        return outcomes;
    }
}
