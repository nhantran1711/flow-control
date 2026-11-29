package io.flowcontrol;

import io.flowcontrol.provider.CapacityGate;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.SimulatedProvider;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class Main {

    public static void main(String[] args) throws Exception {

        // Create a capacity gate with 40 workers, a queue of 100, and a max wait of 200ms
        CapacityGate gateA = new CapacityGate(40, 100, Duration.ofMillis(200));

        // Create a simulated provider with a mean latency of 80ms, a 0.1% failure rate, and a 2% decline rate
        SimulatedProvider providerA = new SimulatedProvider("provider-a", Duration.ofMillis(80), 0.001, 0.02, gateA);

        // A burst that fits in the workers, then one far bigger than workers + line
        runBurst(providerA, 40);
        runBurst(providerA, 300);
    }

    // Sends `charges` requests at the same moment and prints what happened to them
    private static void runBurst(SimulatedProvider provider, int charges) throws Exception {
        List<Future<ChargeResult>> futures = new ArrayList<>();

        // Use a virtual thread executor so that we can have many threads without using many OS threads
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < charges; i++) {
                futures.add(executor.submit(() -> provider.charge(1_000))); // $10.00, in cents
            }
        }

        // Tally outcomes, and the latency of the charges that got a worker
        Map<ChargeOutcome, Integer> counts = new EnumMap<>(ChargeOutcome.class);
        Duration servedTotal = Duration.ZERO;
        Duration servedMax = Duration.ZERO;
        int served = 0;

        // Wait for all the charges to finish and tally the results
        for (Future<ChargeResult> future : futures) {

            ChargeResult result = future.get();
            counts.merge(result.outcome(), 1, Integer::sum);

            // Only count the latency of charges that got a worker. Rejected charges never got a worker, so they don't count.
            if (result.outcome() != ChargeOutcome.REJECTED) {
                served++;
                servedTotal = servedTotal.plus(result.latency());
                if (result.latency().compareTo(servedMax) > 0) {
                    servedMax = result.latency();
                }
            }
        }

        System.out.printf("Burst of %d charges (%s)%n", charges, provider.getId());
        System.out.println("  Outcomes: " + counts);

        // Print the average and max latency of the charges that got a worker. Rejected charges never got a worker, so they don't count.
        if (served > 0) {
            System.out.printf("  Served latency: average %d ms, max %d ms%n",
                    servedTotal.dividedBy(served).toMillis(), servedMax.toMillis());
        }
    }
}
