package io.flowcontrol;

import io.flowcontrol.provider.CapacityGate;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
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

    // How long a request may wait in a provider's line for a free worker
    private static final Duration MAX_QUEUE_WAIT = Duration.ofMillis(200);

    // Every provider declines 2% of charges (the customer's bank says no)
    private static final double DECLINE_RATE = 0.02;





    
    // One charge's result, and which provider it was sent to
    private record Routed(SimulatedProvider provider, ChargeResult result) {}



    public static void main(String[] args) throws Exception {

        // Together the providers can handle 1,000 req/s. 900 req/s should fit, 2,000 req/s can't.
        runLoad(900, Duration.ofSeconds(5));
        runLoad(2_000, Duration.ofSeconds(5));
    }

    // Run a load test through a round-robin router against fresh providers, so their ledgers only hold this run
    private static void runLoad(int ratePerSecond, Duration duration) throws Exception {
        List<SimulatedProvider> providers = newProviders();
        Router router = Router.roundRobin(providers);

        List<Routed> routed;

        // Send the load, then close the providers to wait for any leftover work they were still doing after the caller gave up
        try {
            routed = sendLoad(router, ratePerSecond, duration);
        } finally {
            // Closing a provider waits for charges it was still doing after the caller gave up
            providers.forEach(SimulatedProvider::close);
        }

        printReport(providers, ratePerSecond, duration, routed);
    }

    // The three providers from the scenario: capacity, mean latency and failure rate (1 - reliability)
    private static List<SimulatedProvider> newProviders() {
        return List.of(
                newProvider("provider-a", 500, Duration.ofMillis(80), 0.001),   // 99.9% reliable
                newProvider("provider-b", 300, Duration.ofMillis(120), 0.005),  // 99.5% reliable
                newProvider("provider-c", 200, Duration.ofMillis(50), 0.0001)); // 99.99% reliable
    }

    // Sizes a provider from its capacity with Little's law (in flight = rate x time)
    private static SimulatedProvider newProvider(String id, int capacityPerSecond, Duration meanLatency, double failureRate) {
        int workers = perSecondFor(capacityPerSecond, meanLatency);      // A: 500/s x 0.08 s = 40
        int maxQueued = perSecondFor(capacityPerSecond, MAX_QUEUE_WAIT); // A: 500/s x 0.2 s = 100

        // The provider's gate limits how many requests it works on at once, and how long a request may wait for a free worker
        CapacityGate gate = new CapacityGate(workers, maxQueued, MAX_QUEUE_WAIT);

        
        return new SimulatedProvider(id, meanLatency, failureRate, DECLINE_RATE, gate);
    }

    // How many requests arrive in `time` at `ratePerSecond`
    private static int perSecondFor(int ratePerSecond, Duration time) {
        return (int) Math.round(ratePerSecond * time.toNanos() / 1e9);
    }

    // Send charges at the given rate for the given duration, letting the router pick each one's provider
    private static List<Routed> sendLoad(Router router, int ratePerSecond, Duration duration) throws Exception {

        // How many charges to send in total
        long totalCharges = ratePerSecond * duration.toSeconds();
        List<Future<Routed>> futures = new ArrayList<>();

        // Use a virtual thread executor so that we can have many threads without using many OS threads
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();

            while (futures.size() < totalCharges) {
                // How many charges should have started by now, if they arrived exactly on schedule
                long elapsedNanos = System.nanoTime() - start;
                long due = Math.min(totalCharges, elapsedNanos * ratePerSecond / 1_000_000_000L);

                // Catch up to the schedule, then check again in about a millisecond
                while (futures.size() < due) {
                    SimulatedProvider provider = router.pick();
                    futures.add(executor.submit(
                            () -> new Routed(provider, provider.charge(1_000, TIMEOUT)))); // $10.00, in cents
                }
                Thread.sleep(1);
            }
        } // closing the executor waits for every caller to get an answer or give up

        // Collect the results in the order the charges were sent
        List<Routed> routed = new ArrayList<>(futures.size());
        for (Future<Routed> future : futures) {
            routed.add(future.get());
        }

        return routed;
    }

    // Prints one row per provider plus a total, comparing what the caller saw with what was actually charged
    private static void printReport(List<SimulatedProvider> providers, int ratePerSecond, Duration duration, List<Routed> routed) {
        System.out.printf("Load of %,d req/s for %d s, round robin, timeout %d ms: %,d charges%n",
                ratePerSecond, duration.toSeconds(), TIMEOUT.toMillis(), routed.size());
        System.out.printf("  %-11s %7s %9s %8s %7s %7s  %s%n",
                "provider", "sent", "rejected", "unknown", "P50", "P99", "charged without caller knowing");

        long ledgerApprovedTotal = 0;

        // Print one row per provider, then a total row
        for (SimulatedProvider provider : providers) {
            List<ChargeResult> results = routed.stream()
                    .filter(r -> r.provider() == provider)
                    .map(Routed::result)
                    .toList();

            // How many charges the provider recorded as approved, even if the caller never got an answer
            long ledgerApproved = provider.countInLedger(ChargeOutcome.APPROVED);
            ledgerApprovedTotal += ledgerApproved;

            // Print the row for this provider, including how many charges were approved but the caller never heard about
            printRow(provider.getId(), results, ledgerApproved);
        }

        printRow("total", routed.stream().map(Routed::result).toList(), ledgerApprovedTotal);
    }

    // One row of the report: share rejected or unknown, answered latency, and approvals the caller never heard about
    private static void printRow(String name, List<ChargeResult> results, long ledgerApproved) {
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
        long hidden = ledgerApproved - counts.getOrDefault(ChargeOutcome.APPROVED, 0);
        System.out.printf("  %-11s %,7d %8.1f%% %7.1f%% %7s %7s  %,d%n",
                name, total,
                percent(counts.getOrDefault(ChargeOutcome.REJECTED, 0), total),
                percent(counts.getOrDefault(ChargeOutcome.UNKNOWN, 0), total),
                percentile(answered, 0.50), percentile(answered, 0.99),
                hidden);
    }

    private static double percent(long part, long whole) {
        return whole == 0 ? 0 : 100.0 * part / whole;
    }

    // Nearest-rank percentile of sorted latencies, as text such as "75 ms", or "-" if there are none
    private static String percentile(List<Duration> sorted, double p) {
        if (sorted.isEmpty()) return "-";
        int rank = (int) Math.ceil(p * sorted.size()); // 1-based position in the sorted list

        return sorted.get(Math.max(rank, 1) - 1).toMillis() + " ms";
    }
}
