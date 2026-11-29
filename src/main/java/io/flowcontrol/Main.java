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

    // How long the caller waits for a provider's answer before giving up
    private static final Duration TIMEOUT = Duration.ofMillis(250);

    
    
    
    public static void main(String[] args) throws Exception {

        // Provider A can handle about 500 req/s. Send it a load well under that, then 4x over it.
        runLoad(400, Duration.ofSeconds(5));
        runLoad(2_000, Duration.ofSeconds(5));
    }

    // Run a load test against a fresh provider A, so its ledger only holds this run's charges
    private static void runLoad(int ratePerSecond, Duration duration) throws Exception {
        SimulatedProvider provider = newProviderA();

        List<ChargeResult> results;
        try (provider) {
            results = sendLoad(provider, ratePerSecond, duration);
        } // closing the provider waits for charges it was still doing after the caller gave up

        printReport(provider, ratePerSecond, duration, results);
    }

    private static SimulatedProvider newProviderA() {
        // Create a capacity gate with 40 workers, a queue of 100, and a max wait of 200ms
        CapacityGate gateA = new CapacityGate(40, 100, Duration.ofMillis(200));

        // Create a simulated provider with a mean latency of 80ms, a 0.1% failure rate, and a 2% decline rate
        return new SimulatedProvider("provider-a", Duration.ofMillis(80), 0.001, 0.02, gateA);
    }

    // Send a load of charges to the provider at the given rate for the given duration, and return what the caller saw
    private static List<ChargeResult> sendLoad(SimulatedProvider provider, int ratePerSecond, Duration duration) throws Exception {
        
        // How many charges to send in total
        long totalCharges = ratePerSecond * duration.toSeconds();
        List<Future<ChargeResult>> futures = new ArrayList<>();

        // Use a virtual thread executor so that we can have many threads without using many OS threads
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();

            while (futures.size() < totalCharges) {
                // How many charges should have started by now, if they arrived exactly on schedule
                long elapsedNanos = System.nanoTime() - start;
                long due = Math.min(totalCharges, elapsedNanos * ratePerSecond / 1_000_000_000L);

                // Catch up to the schedule, then check again in about a millisecond
                while (futures.size() < due) {
                    futures.add(executor.submit(() -> provider.charge(1_000, TIMEOUT))); // $10.00, in cents
                }
                Thread.sleep(1);
            }
        } // closing the executor waits for every caller to get an answer or give up

        // Collect the results in the order the charges were sent, so we can report what the caller saw
        List<ChargeResult> results = new ArrayList<>(futures.size());
        for (Future<ChargeResult> future : futures) {
            results.add(future.get());
        }

        return results;
    }

    // Prints what the caller saw, then compares it with what the provider actually charged
    private static void printReport(SimulatedProvider provider, int ratePerSecond, Duration duration, List<ChargeResult> results) {
        
        Map<ChargeOutcome, Integer> counts = new EnumMap<>(ChargeOutcome.class);
        List<Duration> answered = new ArrayList<>();


        // Count what the caller saw, and collect the latencies of charges that were answered in time                         
        for (ChargeResult result : results) {
            counts.merge(result.outcome(), 1, Integer::sum);

            // Only count the latencies of charges that were answered in time. Rejected and UNKNOWN charges are not included.
            if (result.outcome() != ChargeOutcome.REJECTED && result.outcome() != ChargeOutcome.UNKNOWN) {
                answered.add(result.latency());
            }
        }

        // Percentiles need the latencies in order
        answered.sort(null);

        // Print what the caller saw, then compare it with what the provider actually charged
        int total = results.size();
        System.out.printf("Load of %,d req/s for %d s, timeout %d ms (%s): %,d charges%n",
                ratePerSecond, duration.toSeconds(), TIMEOUT.toMillis(), provider.getId(), total);
        System.out.println("  Caller saw: " + counts);
        System.out.printf("  Rejected %.1f%%, timed out (UNKNOWN) %.1f%%%n",
                percent(counts.getOrDefault(ChargeOutcome.REJECTED, 0), total),
                percent(counts.getOrDefault(ChargeOutcome.UNKNOWN, 0), total));

        // Print the latency percentiles of the charges answered in time
        if (!answered.isEmpty()) {
            System.out.printf("  Answered latency: P50 %d ms, P95 %d ms, P99 %d ms, max %d ms%n", percentileMillis(answered, 0.50), 
                percentileMillis(answered, 0.95),
                percentileMillis(answered, 0.99), percentileMillis(answered, 1.00));
        }

        // The point of this step: the provider charged more customers than the caller knows about
        long callerApproved = counts.getOrDefault(ChargeOutcome.APPROVED, 0);
        long ledgerApproved = provider.countInLedger(ChargeOutcome.APPROVED);
        System.out.printf("  Approved: caller knows of %,d, provider ledger has %,d -> %,d charged without the caller knowing%n",
                callerApproved, ledgerApproved, ledgerApproved - callerApproved);
    }

    private static double percent(long part, long whole) {
        return 100.0 * part / whole;
    }

    // Nearest-rank percentile of sorted latencies, in milliseconds
    private static long percentileMillis(List<Duration> sorted, double p) {
        int rank = (int) Math.ceil(p * sorted.size()); // 1-based position in the sorted list

        return sorted.get(Math.max(rank, 1) - 1).toMillis();
    }
}
