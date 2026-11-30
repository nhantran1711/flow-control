package io.flowcontrol;

import io.flowcontrol.FlowControlConfig.ProviderSpec;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

public class Main {

    // How long the caller waits for a provider's answer before giving up
    private static final Duration TIMEOUT = Duration.ofMillis(250);

    // How long a request may wait in a provider's line for a free worker
    private static final Duration MAX_QUEUE_WAIT = Duration.ofMillis(200);

    // Every provider declines 2% of charges (the customer's bank says no)
    private static final double DECLINE_RATE = 0.02;

    // The three providers from the scenario: capacity, mean latency and failure rate (1 - reliability)
    private static final List<ProviderSpec> SPECS = List.of(
            new ProviderSpec("provider-a", 500, Duration.ofMillis(80), 0.001),   // 99.9% reliable
            new ProviderSpec("provider-b", 300, Duration.ofMillis(120), 0.005),  // 99.5% reliable
            new ProviderSpec("provider-c", 200, Duration.ofMillis(50), 0.0001)); // 99.99% reliable





    
    // One charge's result, which provider it was sent to, and how urgent it was
    private record Routed(Provider provider, Priority priority, ChargeResult result) {}

    // What happens to traffic over a provider's capacity
    private enum Shedding {
        NONE("no limits"), REJECT("limit, reject excess"), QUEUE("limit, queue excess");

        private final String label;

        Shedding(String label) {
            this.label = label;
        }
    }



    public static void main(String[] args) throws Exception {

        // Bursty: 450 req/s on average (150/s per provider, under every capacity), but arriving in clumps every 200 ms
        for (Shedding mode : Shedding.values()) {
            runLoad(450, Duration.ofMillis(200), Duration.ofSeconds(5), mode, 0);
        }

        // Steady overload: 2,000 req/s against 1,000 req/s of capacity, half of it batch. Rejecting treats both alike; the queue lets checkouts go first
        runLoad(2_000, Duration.ZERO, Duration.ofSeconds(5), Shedding.REJECT, 0.5);
        runLoad(2_000, Duration.ZERO, Duration.ofSeconds(5), Shedding.QUEUE, 0.5);
    }

    // Run a load test through a round-robin router against fresh providers, so their ledgers only hold this run
    private static void runLoad(int ratePerSecond, Duration burstEvery, Duration duration, Shedding mode, double batchShare) throws Exception {
        List<SimulatedProvider> providers = SPECS.stream().map(Main::newProvider).toList();

        // With limits, each provider sits behind a token bucket at its capacity; excess is refused, or waits while there's time
        List<Provider> routes = new ArrayList<>();
        for (int i = 0; i < providers.size(); i++) {
            SimulatedProvider provider = providers.get(i);
            ProviderSpec spec = SPECS.get(i);
            routes.add(switch (mode) {
                case NONE -> provider;
                case REJECT -> provider.limitedTo(spec.capacityPerSecond());
                case QUEUE -> provider.queuedTo(spec.queueRatePerSecond(), TIMEOUT, spec.serviceTime());
            });
        }
        Router router = Router.roundRobin(routes);

        List<Routed> routed;

        // Send the load, then close the providers to wait for any leftover work they were still doing after the caller gave up
        try {
            routed = sendLoad(router, ratePerSecond, burstEvery, duration, batchShare);
        } finally {
            // Closing a provider waits for charges it was still doing after the caller gave up
            providers.forEach(SimulatedProvider::close);
        }

        // Print a report comparing what the caller saw with what the providers actually did, including charges that were approved but the caller never heard about
        printReport(providers, ratePerSecond, burstEvery, duration, mode, routed);
    }

    // Sizes a provider from its capacity with Little's law (A: 40 workers, line of 100)
    private static SimulatedProvider newProvider(ProviderSpec spec) {
        return SimulatedProvider.withCapacity(spec.id(), spec.capacityPerSecond(), spec.meanLatency(), spec.failureRate(), DECLINE_RATE, MAX_QUEUE_WAIT);
    }

    // Send charges at the given rate for the given duration, letting the router pick each one's provider; bursty if burstEvery > 0
    private static List<Routed> sendLoad(Router router, int ratePerSecond, Duration burstEvery, Duration duration, double batchShare) throws Exception {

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

                // Bursty: a whole burst's worth is due at the start of each burst period, instead of spread evenly
                if (burstEvery.isPositive()) {
                    long bursts = elapsedNanos / burstEvery.toNanos() + 1;
                    due = Math.min(totalCharges, bursts * ratePerSecond * burstEvery.toNanos() / 1_000_000_000L);
                }

                // Catch up to the schedule, then check again in about a millisecond
                while (futures.size() < due) {
                    Provider provider = router.pick();
                    Priority priority = ThreadLocalRandom.current().nextDouble() < batchShare ? Priority.BATCH : Priority.INTERACTIVE;
                    futures.add(executor.submit(
                            () -> new Routed(provider, priority, provider.charge(UUID.randomUUID().toString(), 1_000, TIMEOUT, priority)))); // a new payment, $10.00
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
    private static void printReport(List<SimulatedProvider> providers, int ratePerSecond, Duration burstEvery, Duration duration, Shedding mode, List<Routed> routed) {
        String shape = burstEvery.isPositive() ? "in bursts every " + burstEvery.toMillis() + " ms" : "steady";
        System.out.printf("Load of %,d req/s %s for %d s, round robin, timeout %d ms, %s: %,d charges%n",
                ratePerSecond, shape, duration.toSeconds(), TIMEOUT.toMillis(), mode.label, routed.size());
        System.out.printf("  %-11s %7s %9s %8s %7s %7s  %s%n",
                "provider", "sent", "rejected", "unknown", "P50", "P99", "charged without caller knowing");

        long ledgerApprovedTotal = 0;

        // Print one row per provider, then a total row
        for (SimulatedProvider provider : providers) {
            List<ChargeResult> results = routed.stream()
                    .filter(r -> r.provider().getId().equals(provider.getId())) // by id, since the route may be a wrapper
                    .map(Routed::result)
                    .toList();

            // How many charges the provider recorded as approved, even if the caller never got an answer
            long ledgerApproved = provider.countInLedger(ChargeOutcome.APPROVED);
            ledgerApprovedTotal += ledgerApproved;

            // Print the row for this provider, including how many charges were approved but the caller never heard about
            printRow(provider.getId(), results, ledgerApproved);
        }

        printRow("total", routed.stream().map(Routed::result).toList(), ledgerApprovedTotal);

        // With mixed traffic, also split by priority; the provider's books don't record priority, so no hidden count here
        if (routed.stream().anyMatch(r -> r.priority() == Priority.BATCH)) {
            for (Priority priority : Priority.values()) {
                printRow(priority.name().toLowerCase(), routed.stream().filter(r -> r.priority() == priority).map(Routed::result).toList(), -1);
            }
        }
    }

    // One row of the report: share rejected or unknown, answered latency, and approvals the caller never heard about
    private static void printRow(String name, List<ChargeResult> results, long ledgerApproved) {
        Map<ChargeOutcome, Integer> counts = new EnumMap<>(ChargeOutcome.class);
        List<Duration> answered = new ArrayList<>();

        for (ChargeResult result : results) {
            counts.merge(result.outcome(), 1, Integer::sum);

            // Only count the latencies of charges that were answered in time. Rejected and UNKNOWN charges are not included.
            if (result.outcome() != ChargeOutcome.REJECTED && result.outcome() != ChargeOutcome.UNKNOWN) {
                answered.add(result.latency());
            }
        }

        // Percentiles need the latencies in order
        answered.sort(null);

        int total = results.size();
        String hidden = ledgerApproved < 0 ? "-" : String.format("%,d", ledgerApproved - counts.getOrDefault(ChargeOutcome.APPROVED, 0));
        System.out.printf("  %-11s %,7d %8.1f%% %7.1f%% %7s %7s  %s%n",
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
