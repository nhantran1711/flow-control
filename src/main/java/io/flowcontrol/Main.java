package io.flowcontrol;

import io.flowcontrol.FlowControlConfig.ProviderSpec;
import io.flowcontrol.FlowControlConfig.Retry;
import io.flowcontrol.FlowControlConfig.Settings;
import io.flowcontrol.control.Controller;
import io.flowcontrol.limit.CircuitBreaker;
import io.flowcontrol.engine.ChargeService;
import io.flowcontrol.engine.ChargeService.Charge;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.function.LongUnaryOperator;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The benchmark: each traffic pattern against each setup (router + overload handling), repeated to show how noisy the numbers are. */
public class Main {

    // How long the caller waits for a provider's answer before giving up
    private static final Duration TIMEOUT = Duration.ofMillis(250);

    // How long a request may wait in a provider's line for a free worker
    private static final Duration MAX_QUEUE_WAIT = Duration.ofMillis(200);

    // Every provider declines 2% of charges (the customer's bank says no)
    private static final double DECLINE_RATE = 0.02;

    // The three providers from the scenario: capacity, mean latency and failure rate (1 - reliability)
    private static final List<ProviderSpec> SPECS = List.of(
            new ProviderSpec("provider-a", 500, Duration.ofMillis(80), 0.001, 2.9),   // 99.9% reliable, 2.9% fee
            new ProviderSpec("provider-b", 300, Duration.ofMillis(120), 0.005, 2.5),  // 99.5% reliable, 2.5% fee
            new ProviderSpec("provider-c", 200, Duration.ofMillis(50), 0.0001, 3.1)); // 99.99% reliable, 3.1% fee

    // Every run lasts this long, half of each run's charges are batch, and each scenario is repeated this many times
    private static final Duration RUN = Duration.ofSeconds(3);
    private static final double BATCH_SHARE = 0.5;
    private static final int REPEATS = 3;

    // One charge's result, which provider it was sent to, and how urgent it was
    // overhead: the caller's wait minus the provider time the server reports (HTTP, admission, store hops; step 44d2)
    private record Routed(String providerId, Priority priority, ChargeResult result, Duration overhead) {}

    // What happens to traffic over a provider's capacity: none (week 1), reject at 100% (step 11) or 90%, or week 2's queue + priority
    private enum Shedding { NONE, REJECT, REJECT_90, QUEUE }

    // One row of the benchmark: which router, how overload is handled, and how old the router's stats are (zero = live)
    // Circuit breakers: none, each deciding alone (step 25), or as one group that never opens them all (step 27b)
    private enum Breakers { NONE, ALONE, GROUP }

    private record Setup(String label, Router.Strategy routing, Shedding shedding, Duration statsAge, boolean spillover, Breakers breakers, Retry retry, boolean reconcile, boolean controller, boolean aimd) {}

    // Step 26's retries (up to 2, waiting 5-10 ms then 10-20 ms) without a budget worth the name, and with step 27's 10% budget
    private static final Retry RETRIES = new Retry(2, Duration.ofMillis(10), Duration.ofMillis(50), 100);
    private static final Retry BUDGETED = new Retry(2, Duration.ofMillis(10), Duration.ofMillis(50), 0.1);

    // The week 5 chain: week 1, week 4, + systemic mode (the server's default), + AIMD rates (step 32, off in the server)
    private static final List<Setup> SETUPS = List.of(
            new Setup("week 1", Router.Strategy.ROUND_ROBIN, Shedding.NONE, Duration.ZERO, false, Breakers.NONE, Retry.NONE, false, false, false),
            new Setup("week 4", Router.Strategy.SCORED, Shedding.QUEUE, Duration.ZERO, true, Breakers.GROUP, BUDGETED, true, false, false),
            new Setup("+ systemic mode", Router.Strategy.SCORED, Shedding.QUEUE, Duration.ZERO, true, Breakers.GROUP, BUDGETED, true, true, false),
            new Setup("+ AIMD rates", Router.Strategy.SCORED, Shedding.QUEUE, Duration.ZERO, true, Breakers.GROUP, BUDGETED, true, true, true));

    // A traffic pattern: how many charges should have arrived `elapsed` nanoseconds into the run
    private record Load(String name, LongUnaryOperator arrivedBy, List<Fault> faults) {

        Load(String name, LongUnaryOperator arrivedBy) {
            this(name, arrivedBy, List.of());
        }
    }

    // Trouble injected into one provider for part of the run: answers latencyFactor x slower and failureRate of charges failing
    private record Fault(String provider, Duration from, Duration until, double latencyFactor, double failureRate) {

        boolean activeAt(long elapsedNanos) {
            return elapsedNanos >= from.toNanos() && elapsedNanos < until.toNanos();
        }
    }

    // The providers can handle 1,000 req/s together
    private static final List<Load> LOADS = List.of(
            new Load("steady 900/s (fits on average)", e -> e * 900 / 1_000_000_000L),
            new Load("steady 2,000/s (2x overload)", e -> e * 2_000 / 1_000_000_000L),
            new Load("bursts: 450/s arriving in clumps every 200 ms", e -> (e / 200_000_000L + 1) * 90),
            new Load("spike: 600/s, then 3,000/s for 1 s, then 600/s", Main::spikeArrivals),
            new Load("900/s, B 4x slower from 1 s to 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-b", Duration.ofSeconds(1), Duration.ofSeconds(2), 4, 0.005))),
            new Load("900/s, C fails half its charges from 1 s to 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-c", Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 0.5))),
            new Load("900/s, C stops answering (20x slower: every charge times out) from 1 s to 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-c", Duration.ofSeconds(1), Duration.ofSeconds(2), 20, 0.0001))),
            new Load("900/s, everyone is flaky: every provider fails 40% from 1 s to 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-a", Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 0.4),
                            new Fault("provider-b", Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 0.4),
                            new Fault("provider-c", Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 0.4))),
            new Load("900/s, B flaps: fails everything for 200 ms, three times between 1 s and 2 s", e -> e * 900 / 1_000_000_000L,
                    List.of(new Fault("provider-b", Duration.ofMillis(1_000), Duration.ofMillis(1_200), 1, 1.0),
                            new Fault("provider-b", Duration.ofMillis(1_400), Duration.ofMillis(1_600), 1, 1.0),
                            new Fault("provider-b", Duration.ofMillis(1_800), Duration.ofMillis(2_000), 1, 1.0))),
            new Load("900/s, everyone degrades gradually: failures 0% → 60% from 0.5 s to 2 s, then stop", e -> e * 900 / 1_000_000_000L,
                    ramp(List.of("provider-a", "provider-b", "provider-c"), 500, 2_000, 1, 1, 0, 0.6)),
            new Load("900/s, B slows gradually: 1x → 5x from 0.5 s to 2 s, then normal", e -> e * 900 / 1_000_000_000L,
                    ramp(List.of("provider-b"), 500, 2_000, 1, 5, 0.005, 0.005)),
            new Load("900/s, everyone flickers: fails 50% for 100 ms every 300 ms from 0.5 s to 2.5 s", e -> e * 900 / 1_000_000_000L,
                    flicker(List.of("provider-a", "provider-b", "provider-c"), 500, 2_500, 100, 300, 0.5)));

    // A fault that changes gradually: 100 ms windows from fromMs to untilMs, latency and failures moving in a straight line
    private static List<Fault> ramp(List<String> providers, long fromMs, long untilMs, double startFactor, double endFactor, double startFailures, double endFailures) {
        
        List<Fault> faults = new ArrayList<>();
        
        int steps = (int) ((untilMs - fromMs) / 100);
        
        // The latency and failure rate change in a straight line over the run, so each 100 ms window is a step
        for (int i = 0; i < steps; i++) {
            double t = (i + 1.0) / steps;
            for (String provider : providers) {
                faults.add(new Fault(provider, Duration.ofMillis(fromMs + i * 100), Duration.ofMillis(fromMs + (i + 1) * 100), startFactor + t * (endFactor - startFactor), startFailures + t * (endFailures - startFailures)));
            }
        }
        return faults;
    }

    // A fault that comes and goes: failing for onMs at the start of every everyMs, from fromMs to untilMs
    private static List<Fault> flicker(List<String> providers, long fromMs, long untilMs, long onMs, long everyMs, double failures) {
        List<Fault> faults = new ArrayList<>();
        
        // Every 100 ms window from fromMs to untilMs, each provider is failing for onMs at the start of the window
        for (long start = fromMs; start < untilMs; start += everyMs) {
            for (String provider : providers) {
                faults.add(new Fault(provider, Duration.ofMillis(start), Duration.ofMillis(start + onMs), 1, failures));
            }
        }
        return faults;
    }

    // What one run measured
    private record Metrics(double rejected, double failed, double unknown, double hidden, double doubleCharges, double admittedPerSecond, double overheadAvg, double overheadP99, double p99, double checkoutRejected, double stillUnknown, double modeSwitches, double onAtMs) {}

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("--http")) {
            runHttp(Arrays.copyOfRange(args, 1, args.length));
            return;
        }
        System.out.printf("Timeout %d ms, %d s per run, %.0f%% batch, %d runs each: median (min-max)%n",
                TIMEOUT.toMillis(), RUN.toSeconds(), BATCH_SHARE * 100, REPEATS);

        // With arguments, only the loads whose name contains one of them, e.g. `Main flaky 2,000`
        List<Load> chosen = args.length == 0 ? LOADS
                : LOADS.stream().filter(l -> Arrays.stream(args).anyMatch(a -> l.name().contains(a))).toList();

        for (Load load : chosen) {
            Map<String, List<Metrics>> results = new LinkedHashMap<>();

            // Modes take turns within each repeat, so a slow moment on this machine doesn't all land on one mode
            for (int run = 0; run < REPEATS; run++) {
                for (Setup setup : SETUPS) {
                    results.computeIfAbsent(setup.label(), s -> new ArrayList<>()).add(runLoad(load, setup));
                    System.err.print(".");
                }
            }
            System.err.println();
            printSummary(load, results);
        }
    }

    // Run one load through the setup's router against fresh providers, so their ledgers only hold this run
    private static Metrics runLoad(Load load, Setup setup) throws Exception {
        List<SimulatedProvider> providers = SPECS.stream().map(Main::newProvider).toList();
        CircuitBreaker.Group group = new CircuitBreaker.Group(); // only used by the grouped setup

        // With limits, each provider sits behind a token bucket at its capacity; excess is refused, or waits while there's time
        List<Router.Weighted> routes = new ArrayList<>();
        for (int i = 0; i < providers.size(); i++) {
            SimulatedProvider provider = providers.get(i);
            ProviderSpec spec = SPECS.get(i);
            Provider route = switch (setup.shedding()) {
                case NONE -> provider;
                case REJECT -> provider.limitedTo(spec.capacityPerSecond());
                case REJECT_90 -> provider.limitedTo(spec.queueRatePerSecond());
                case QUEUE -> provider.measured().queuedTo(spec.queueRatePerSecond(), TIMEOUT, spec.serviceTime()); // as in the server
            };
            Provider guardedRoute = switch (setup.breakers()) { // the breaker outside the queue, as in the server
                case NONE -> route;
                case ALONE -> route.guarded();
                case GROUP -> route.guarded(group);
            };
            Provider seen = setup.statsAge().isPositive() ? new StaleStats(guardedRoute, setup.statsAge()) : guardedRoute;
            routes.add(new Router.Weighted(seen, spec.weightFor(setup.routing(), TIMEOUT), spec.feePercent(), spec.meanLatency())); // as in the server
        }
        Router router = Router.create(setup.routing(), routes, TIMEOUT);

        // The real engine, so spillover and idempotency are part of what's measured; the API's own limits are set out of the way
        Settings settings = new Settings(TIMEOUT, MAX_QUEUE_WAIT, DECLINE_RATE, 1_000_000, 1_000_000, setup.routing(), setup.spillover(), setup.retry(), FlowControlConfig.Reconcile.DEFAULT, FlowControlConfig.ControllerSettings.OFF, SPECS, null, 1);
        ChargeService service = new ChargeService(router, settings);

        // The control loop over the same providers, ticking every 100 ms during the run, as in the server
        List<Controller.Controlled> controlled = new ArrayList<>();
        for (int i = 0; i < routes.size(); i++) {
            controlled.add(new Controller.Controlled(routes.get(i).provider(), SPECS.get(i).meanLatency(), SPECS.get(i).capacityPerSecond()));
        }

        // The controller is ticking in the background; in systemic trouble it holds the breakers and pauses retries (AIMD off, as in the server)
        Controller controller = new Controller(controlled, setup.aimd(), List.of(group::hold, service::pauseRetries));
        ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor();

        if (setup.controller()) {
            ticker.scheduleWithFixedDelay(controller::tickNow, 100, 100, TimeUnit.MILLISECONDS);
        }

        List<Routed> routed;

        // Send the load, then close the providers to wait for any leftover work they were still doing after the caller gave up
        try {
            routed = sendLoad(service, load, providers);
        } finally {
            ticker.shutdownNow();
            providers.forEach(SimulatedProvider::close);
        }

        // Every provider has finished now; with the reconciler on, let it look everything up once (as if 5 s had passed)
        if (setup.reconcile()) {
            service.reconcile(System.nanoTime() + Duration.ofSeconds(5).toNanos());
        }
        long ledgerApproved = providers.stream().mapToLong(p -> p.countInLedger(ChargeOutcome.APPROVED)).sum();
        List<Controller.Decision> decisions = controller.decisions();
        long switches = decisions.stream().filter(d -> d.change().startsWith("systemic mode")).count();
        long onAtMs = decisions.stream().filter(d -> d.change().startsWith("systemic mode on")).mapToLong(d -> d.tick() * 100).findFirst().orElse(-1);
        return measure(ledgerApproved, SimulatedProvider.doubleCharges(providers), routed, service.openUnknowns(), switches, onAtMs);
    }

    // Sizes a provider from its capacity with Little's law (A: 40 workers, line of 100)
    private static SimulatedProvider newProvider(ProviderSpec spec) {
        return SimulatedProvider.withCapacity(spec.id(), spec.capacityPerSecond(), spec.meanLatency(), spec.failureRate(), DECLINE_RATE, MAX_QUEUE_WAIT);
    }

    // Send charges on the load's schedule for one run, letting the router pick each one's provider
    private static List<Routed> sendLoad(ChargeService service, Load load, List<SimulatedProvider> providers) throws Exception {
        List<Future<Routed>> futures = new ArrayList<>();
        Map<SimulatedProvider, Fault> degraded = new HashMap<>(); // the fault each provider is in right now

        // Use a virtual thread executor so that we can have many threads without using many OS threads
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();

            for (long elapsed = 0; elapsed < RUN.toNanos(); elapsed = System.nanoTime() - start) {

                // Catch up to the schedule, then check again in about a millisecond
                applyFaults(load, providers, degraded, elapsed);
                long due = load.arrivedBy().applyAsLong(elapsed);
                while (futures.size() < due) {
                    Priority priority = ThreadLocalRandom.current().nextDouble() < BATCH_SHARE ? Priority.BATCH : Priority.INTERACTIVE;

                    // The service picks on the charge's own thread, just before charging, as the server does
                    futures.add(executor.submit(() -> {
                        Charge charge = service.charge("bench", UUID.randomUUID().toString(), 1_000, priority); // a new payment, $10.00
                        return new Routed(charge.provider(), priority, new ChargeResult(charge.outcome(), charge.reference(), charge.latency()), Duration.ZERO); // in-process: no HTTP, no shared store
                    }));
                }
                Thread.sleep(1);
            }
        } // closing the executor waits for every caller to get an answer or give up

        List<Routed> routed = new ArrayList<>(futures.size());
        for (Future<Routed> future : futures) {
            routed.add(future.get());
        }
        return routed;
    }

    // Puts each provider in the condition its faults call for at this moment; `current` remembers which fault, so ramps step through
    private static void applyFaults(Load load, List<SimulatedProvider> providers, Map<SimulatedProvider, Fault> current, long elapsedNanos) {
        for (SimulatedProvider provider : providers) {
            Fault active = load.faults().stream()
                    .filter(f -> f.provider().equals(provider.getId()) && f.activeAt(elapsedNanos))
                    .findFirst().orElse(null);
            if (active != null && !active.equals(current.get(provider))) {
                provider.degrade(active.latencyFactor(), active.failureRate()); // a fault starts, or the next step of a ramp
                current.put(provider, active);
            } else if (active == null && current.remove(provider) != null) {
                provider.recover();                                              // the fault ends
            }
        }
    }

    // 600/s for the first second, 3,000/s for the next, then 600/s again
    private static long spikeArrivals(long elapsedNanos) {
        double s = elapsedNanos / 1e9;
        double arrived = s < 1 ? 600 * s : s < 2 ? 600 + 3_000 * (s - 1) : 3_600 + 600 * (s - 2);
        return (long) arrived;
    }

    // Compares what the caller saw with what the providers' books say actually happened
    private static Metrics measure(long ledgerApproved, long doubleCharges, List<Routed> routed, int stillUnknown, long switches, long onAtMs) {
        Map<ChargeOutcome, Integer> counts = new EnumMap<>(ChargeOutcome.class);
        List<Duration> answered = new ArrayList<>();
        List<Duration> overheads = new ArrayList<>();

        for (Routed r : routed) {
            ChargeOutcome outcome = r.result().outcome();
            counts.merge(outcome, 1, Integer::sum);

            // Only charges answered in time have a meaningful latency; rejected, throttled and UNKNOWN ones don't
            if (outcome != ChargeOutcome.REJECTED && outcome != ChargeOutcome.THROTTLED && outcome != ChargeOutcome.UNKNOWN) {
                answered.add(r.result().latency());
                overheads.add(r.overhead());
            }
        }
        answered.sort(null);
        overheads.sort(null);

        // Approvals in the providers' books that the caller never heard about
        long hidden = ledgerApproved - counts.getOrDefault(ChargeOutcome.APPROVED, 0);

        int total = routed.size();
        return new Metrics(
                percent(counts.getOrDefault(ChargeOutcome.REJECTED, 0) + counts.getOrDefault(ChargeOutcome.THROTTLED, 0), total), // turned away, by a provider or our limit
                percent(counts.getOrDefault(ChargeOutcome.FAILED, 0), total),
                percent(counts.getOrDefault(ChargeOutcome.UNKNOWN, 0), total),
                hidden,
                doubleCharges, // keys the providers approved more than once (must be 0)
                (total - counts.getOrDefault(ChargeOutcome.THROTTLED, 0)) / (double) RUN.toSeconds(), // past the global and merchant limits (only they answer 429; step 44d)
                overheads.stream().mapToLong(Duration::toNanos).average().orElse(0) / 1e6,
                percentileMillis(overheads, 0.99),
                percentileMillis(answered, 0.99),
                rejectedPercent(routed, Priority.INTERACTIVE),
                stillUnknown, // UNKNOWNs nobody has settled: without the reconciler, all of them until a client asks
                switches, onAtMs); // stability: how often systemic mode switched, and when it first came on (-1 = never)
    }

    // Share of this priority's charges that were rejected
    private static double rejectedPercent(List<Routed> routed, Priority priority) {
        List<Routed> mine = routed.stream().filter(r -> r.priority() == priority).toList();
        long rejected = mine.stream().filter(r -> r.result().outcome() == ChargeOutcome.REJECTED || r.result().outcome() == ChargeOutcome.THROTTLED).count();
        return percent(rejected, mine.size());
    }

    // One table per load: a row per mode, each cell the median and the range over the repeats
    private static void printSummary(Load load, Map<String, List<Metrics>> results) {
        System.out.printf("%n== %s%n", load.name());
        System.out.printf("  %-16s %-20s %-18s %-20s %-16s %-16s %-16s %-20s %-16s %-14s %-20s %-14s %-12s %s%n",
                "", "rejected", "failed", "UNKNOWN", "hidden charges", "double charges", "admitted/s", "overhead avg", "overhead P99", "P99 ms", "checkout rejected", "still unknown", "switches", "on at ms");

        for (Map.Entry<String, List<Metrics>> row : results.entrySet()) {
            List<Metrics> runs = row.getValue();
            System.out.printf("  %-16s %-20s %-18s %-20s %-16s %-16s %-16s %-20s %-16s %-14s %-20s %-14s %-12s %s%n", row.getKey(),
                    spread(runs, Metrics::rejected, "%.1f%%"), spread(runs, Metrics::failed, "%.1f%%"), spread(runs, Metrics::unknown, "%.1f%%"),
                    spread(runs, Metrics::hidden, "%,.0f"), spread(runs, Metrics::doubleCharges, "%.0f"), spread(runs, Metrics::admittedPerSecond, "%.0f"), spread(runs, Metrics::overheadAvg, "%.2f"), spread(runs, Metrics::overheadP99, "%.0f"), spread(runs, Metrics::p99, "%.0f"),
                    spread(runs, Metrics::checkoutRejected, "%.1f%%"), spread(runs, Metrics::stillUnknown, "%.0f"), spread(runs, Metrics::modeSwitches, "%.0f"), spread(runs, Metrics::onAtMs, "%.0f"));
        }
    }

    // "median (min-max)" of one metric over the repeats
    private static String spread(List<Metrics> runs, Function<Metrics, Double> metric, String format) {
        List<Double> values = runs.stream().map(metric).sorted().toList();
        String median = String.format(format, values.get(values.size() / 2));
        return median + " (" + String.format(format, values.getFirst()) + "-" + String.format(format, values.getLast()) + ")";
    }

    private static double percent(long part, long whole) {
        return whole == 0 ? 0 : 100.0 * part / whole;
    }

    // ---- --http: the same loads against running servers (docker compose up), over real HTTP; faults go through the simulator ----

    private static final HttpClient HTTP = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(1)).build();
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String SIMULATOR = "http://localhost:9090";
    private static final Duration CHAOS_AT = Duration.ofSeconds(1);
    private static final Duration SETTLE_WITHIN = Duration.ofSeconds(15); // how long a client keeps asking with the same key (step 44c2)
    private static final Duration ASK_EVERY = Duration.ofMillis(500);

    // e.g. Main --http target=http://localhost:8080 instances=http://localhost:8081,http://localhost:8082 label="2 instances" flaky
    private static void runHttp(String[] args) throws Exception {
        String target = "http://localhost:8080";
        List<String> instances = List.of("http://localhost:8081");
        String label = "http";
        double scale = 1;
        String kill = null;
        List<String> words = new ArrayList<>();
        for (String arg : args) {
            if (arg.startsWith("target=")) target = arg.substring(7);
            else if (arg.startsWith("instances=")) instances = List.of(arg.substring(10).split(","));
            else if (arg.startsWith("label=")) label = arg.substring(6);
            else if (arg.startsWith("scale=")) scale = Double.parseDouble(arg.substring(6)); // with compose.bench.yaml: 0.5
            else if (arg.startsWith("kill=")) kill = arg.substring(5); // a Compose service killed 1 s into each measured run (step 44c)
            else words.add(arg);
        }
        double factor = scale;
        List<Load> chosen = (words.isEmpty() ? LOADS : LOADS.stream().filter(l -> words.stream().anyMatch(w -> l.name().contains(w))).toList())
                .stream().map(l -> new Load(l.name(), e -> (long) (l.arrivedBy().applyAsLong(e) * factor), l.faults())).toList();
        System.out.printf("Arrival rates x %s. %s", scale, kill == null ? "" : "Killing " + kill + " at " + CHAOS_AT.toMillis() + " ms of each run. ");
        System.out.printf("HTTP to %s (controllers %s), %d s per run, %.0f%% batch, %d runs each: median (min-max); still unknown = no final answer after %d s of client retries with the same key%n",
                target, instances, RUN.toSeconds(), BATCH_SHARE * 100, REPEATS, SETTLE_WITHIN.toSeconds());

        // A fresh JVM is slow and CPU-hungry until the JIT has compiled the hot paths: ~30 s of the healthy load first (measured, step 43)
        Load warmUp = new Load("warm-up", e -> (long) (e * 900 * factor / 1_000_000_000L));
        warmUp(target, instances, warmUp);
        for (Load load : chosen) {
            List<Metrics> runs = new ArrayList<>();
            for (int run = 0; run < REPEATS; run++) {
                runs.add(httpRun(target, instances, load, kill));
                if (kill != null) {
                    warmUp(target, instances, warmUp); // a restarted JVM is cold again
                }
                System.err.print(".");
            }
            System.err.println();
            printSummary(load, Map.of(label, runs));
        }
    }

    private static void warmUp(String target, List<String> instances, Load warmUp) throws Exception {
        for (int i = 0; i < 8; i++) {
            httpRun(target, instances, warmUp, null);
        }
    }

    // One run over HTTP: open-loop arrivals as in-process, faults via the simulator, the truth from its ledger, mode switches from /controller
    private static Metrics httpRun(String target, List<String> instances, Load load, String kill) throws Exception {
        long approvedBefore = ledgerApproved();
        long doublesBefore = getJson(SIMULATOR + "/sim/double-charges").asLong();
        Map<String, Long> tickBefore = new HashMap<>();
        for (String instance : instances) {
            tickBefore.put(instance, getJson(instance + "/controller").path("latest").path("tick").asLong());
        }

        List<Future<Sent>> futures = new ArrayList<>();
        Map<String, Fault> current = new HashMap<>();
        boolean killed = false;
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();
            for (long elapsed = 0; elapsed < RUN.toNanos(); elapsed = System.nanoTime() - start) {
                applyHttpFaults(load, current, elapsed);

                // Kill one of the instances 1 s into the run, to see how the others handle it; the simulator's ledger will show if any charges were lost
                if (kill != null && !killed && elapsed >= CHAOS_AT.toNanos()) {
                    killed = true;
                    executor.submit(() -> { docker("kill", kill); return null; }); // on its own thread, so arrivals keep their schedule
                }
                long due = load.arrivedBy().applyAsLong(elapsed);
                while (futures.size() < due) {
                    Priority priority = ThreadLocalRandom.current().nextDouble() < BATCH_SHARE ? Priority.BATCH : Priority.INTERACTIVE;
                    String merchant = "bench-" + futures.size() % 1000; // many merchants, so the 200/s merchant limit stays out of the way
                    futures.add(executor.submit(() -> httpCharge(target, merchant, UUID.randomUUID().toString(), priority)));
                }
                Thread.sleep(1);
            }
        } finally {
            for (ProviderSpec spec : SPECS) {
                send(HttpRequest.newBuilder(URI.create(SIMULATOR + "/sim/" + spec.id() + "/condition")).DELETE().build());
            }
        }
        Thread.sleep(1000); // charges the callers gave up on are still finishing at the simulator
        if (killed) {
            docker("start", kill); // back before the clients ask again
            awaitHealthy(instances);
        }

        List<Routed> routed = new ArrayList<>();
        List<Sent> askAgain = new ArrayList<>();
        for (Future<Sent> future : futures) {
            Sent sent = future.get();
            if (sent.routed() != null) routed.add(sent.routed()); // the first answer, as the client saw it
            if (sent.askAgain()) askAgain.add(sent);
        }
        Map<ChargeOutcome, Long> settled = settle(target, askAgain);
        long approvedOnRetry = settled.getOrDefault(ChargeOutcome.APPROVED, 0L);
        long unsettled = settled.getOrDefault(ChargeOutcome.UNKNOWN, 0L);
        if (!askAgain.isEmpty()) {
            System.err.printf("[asked again with the same key: %d; final answers %s]%n", askAgain.size(), settled);
        }

        long switches = 0;
        long onAtMs = -1;
        for (String instance : instances) {
            JsonNode controller;
            try {
                controller = getJson(instance + "/controller");
            } catch (IllegalStateException e) {
                continue; // killed in this run: its decisions died with it
            }
            for (JsonNode decision : controller.path("decisions")) {
                long tick = decision.path("tick").asLong() - tickBefore.get(instance);
                if (tick > 0 && decision.path("change").asString().startsWith("systemic mode")) {
                    switches++;
                    if (decision.path("change").asString().startsWith("systemic mode on") && (onAtMs < 0 || tick * 100 < onAtMs)) {
                        onAtMs = tick * 100;
                    }
                }
            }
        }
        // Approvals the client learned of on a retry aren't hidden, so they come off the ledger's count
        return measure(ledgerApproved() - approvedBefore - approvedOnRetry, getJson(SIMULATOR + "/sim/double-charges").asLong() - doublesBefore, routed, (int) unsettled, switches, onAtMs);
    }

    // What a client was told; routed is null if FlowControl never answered. askAgain: the client must retry with the same key
    private record Sent(String merchant, String key, Priority priority, Routed routed, boolean askAgain) {}

    // Real clients ask again with the same key until the answer is final (step 44c2); UNKNOWN counts the ones still unsettled
    private static Map<ChargeOutcome, Long> settle(String target, List<Sent> pending) throws Exception {
        long deadline = System.nanoTime() + SETTLE_WITHIN.toNanos();
        List<Future<ChargeOutcome>> answers = new ArrayList<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Sent sent : pending) {
                answers.add(executor.submit(() -> {
                    while (System.nanoTime() < deadline) {
                        Routed again = httpCharge(target, sent.merchant(), sent.key(), sent.priority()).routed();
                        ChargeOutcome outcome = again == null ? null : again.result().outcome();
                        if (outcome == ChargeOutcome.APPROVED || outcome == ChargeOutcome.DECLINED || outcome == ChargeOutcome.FAILED) {
                            return outcome; // final: charged, declined, or nothing charged
                        }
                        Thread.sleep(ASK_EVERY); // no answer, 202 UNKNOWN, 409 in progress, 503: ask again later
                    }
                    return ChargeOutcome.UNKNOWN;
                }));
            }
        }
        Map<ChargeOutcome, Long> counts = new EnumMap<>(ChargeOutcome.class);
        for (Future<ChargeOutcome> answer : answers) {
            counts.merge(answer.get(), 1L, Long::sum);
        }
        return counts;
    }

    // One charge over HTTP; the status code says what happened (as the API maps it)
    private static Sent httpCharge(String target, String merchant, String key, Priority priority) throws InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(target + "/charges")).timeout(Duration.ofSeconds(2))
                .header("Content-Type", "application/json").header("Merchant-Id", merchant)
                .header("Idempotency-Key", key)
                .header("Payment-Priority", priority == Priority.BATCH ? "batch" : "interactive")
                .POST(HttpRequest.BodyPublishers.ofString("{\"amountCents\":1000}")).build();
        long start = System.nanoTime();
        try {
            HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
            
            // The server's own error page is HTML, not JSON, so the client can't know what happened
            if (!response.headers().firstValue("Content-Type").orElse("").contains("json")) {
                return new Sent(merchant, key, priority, null, true); // nginx's own error page (instance down): FlowControl never answered, so the outcome is unknown to the client
            }
            ChargeOutcome outcome = switch (response.statusCode()) {
                case 201 -> ChargeOutcome.APPROVED;
                case 402 -> ChargeOutcome.DECLINED;
                case 502 -> ChargeOutcome.FAILED;
                case 429 -> ChargeOutcome.THROTTLED;
                case 202 -> ChargeOutcome.UNKNOWN;
                default -> ChargeOutcome.REJECTED; // 503: refused for capacity, nothing charged
            };
            JsonNode body = JSON.readTree(response.body());
            Duration took = Duration.ofNanos(System.nanoTime() - start);
            Duration overhead = took.minusMillis(body.path("latencyMs").asLong(0));
            Routed routed = new Routed(body.path("provider").asString(null), priority, new ChargeResult(outcome, null, took), overhead);
            boolean storeDown = response.statusCode() == 503 && body.path("detail").asString("").contains("idempotency store unavailable");
            return new Sent(merchant, key, priority, routed, storeDown); // 503 for the store means "retry with the same key"; for capacity, nothing was charged
        } catch (IOException e) {
            return new Sent(merchant, key, priority, null, true); // the server never answered
        }
    }

    // As applyFaults(), but through the simulator's condition endpoint
    private static void applyHttpFaults(Load load, Map<String, Fault> current, long elapsedNanos) throws InterruptedException {
        for (ProviderSpec spec : SPECS) {
            Fault active = load.faults().stream().filter(f -> f.provider().equals(spec.id()) && f.activeAt(elapsedNanos)).findFirst().orElse(null);
            URI condition = URI.create(SIMULATOR + "/sim/" + spec.id() + "/condition");
            if (active != null && !active.equals(current.get(spec.id()))) {
                send(HttpRequest.newBuilder(condition).header("Content-Type", "application/json")
                        .PUT(HttpRequest.BodyPublishers.ofString("{\"latencyFactor\":" + active.latencyFactor() + ",\"failureRate\":" + active.failureRate() + "}")).build());
                current.put(spec.id(), active);
            } else if (active == null && current.remove(spec.id()) != null) {
                send(HttpRequest.newBuilder(condition).DELETE().build());
            }
        }
    }

    // Approved charges in the simulator's books, over every provider
    private static long ledgerApproved() throws InterruptedException {
        long approved = 0;
        for (ProviderSpec spec : SPECS) {
            approved += getJson(SIMULATOR + "/sim/" + spec.id() + "/ledger").path("APPROVED").asLong();
        }
        return approved;
    }

    // kill (SIGKILL: no graceful shutdown) or start one Compose service's container, run from the repo (step 44c)
    private static void docker(String action, String service) throws InterruptedException {
        // plain `docker start` on the container: `docker compose start` would also start its dependencies (Kafka)
        String container = run("docker", "compose", "ps", "-aq", service).strip();
        
        run("docker", action, container);
    }

    private static String run(String... command) throws InterruptedException {
        try {
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            String output = new String(process.getInputStream().readAllBytes());
            
            // The command failed, or it didn't print anything (e.g. `docker compose ps` on a service that doesn't exist)
            if (process.waitFor() != 0 || output.isBlank()) {
                throw new IllegalStateException(String.join(" ", command) + " failed: " + output);
            }
            return output;
        } catch (IOException e) {
            throw new IllegalStateException("couldn't run docker", e);
        }
    }

    // Waits until every instance's health is UP again (it includes Redis), at most 60 s
    private static void awaitHealthy(List<String> instances) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        
        // The server's /actuator/health endpoint is UP only when the Redis connection is working, so the server can accept charges
        for (String instance : instances) {
            HttpRequest health = HttpRequest.newBuilder(URI.create(instance + "/actuator/health")).timeout(Duration.ofSeconds(1)).GET().build();
            while (true) {
                try {
                    if (HTTP.send(health, HttpResponse.BodyHandlers.discarding()).statusCode() == 200) {
                        break;
                    }
                } catch (IOException e) {
                    // not listening yet
                }

                if (System.nanoTime() > deadline) { 
                    throw new IllegalStateException(instance + " not healthy 60 s after the restart");
                }
                Thread.sleep(200);
            }
        }
    }

    private static JsonNode getJson(String url) throws InterruptedException {
        return JSON.readTree(send(HttpRequest.newBuilder(URI.create(url)).GET().build()));
    }

    private static String send(HttpRequest request) throws InterruptedException {
        try {
            return HTTP.send(request, HttpResponse.BodyHandlers.ofString()).body();
        } catch (IOException e) {
            throw new IllegalStateException("benchmark couldn't reach " + request.uri(), e);
        }
    }

    // Shows routers a provider's stats as they were up to `age` ago, the way a shared snapshot would; everything else passes straight through
    private static final class StaleStats implements Provider {
        private final Provider delegate;
        private final long ageNanos;
        private Stats snapshot = Stats.NONE;
        private long takenAt = Long.MIN_VALUE;

        StaleStats(Provider delegate, Duration age) {
            this.delegate = delegate;
            this.ageNanos = age.toNanos();
        }

        @Override public String getId() { return delegate.getId(); }
        @Override public ChargeResult charge(String key, long amountCents, Duration timeout) throws InterruptedException {
            return delegate.charge(key, amountCents, timeout);
        }
        @Override public ChargeResult charge(String key, long amountCents, Duration timeout, Priority priority) throws InterruptedException {
            return delegate.charge(key, amountCents, timeout, priority);
        }
        @Override public Optional<ChargeResult> lookup(String key) { return delegate.lookup(key); }
        @Override public void close() { delegate.close(); }

        @Override
        public synchronized Stats stats() {
            long now = System.nanoTime();
            if (now - takenAt >= ageNanos) {
                snapshot = delegate.stats();
                takenAt = now;
            }
            return snapshot;
        }
    }

    // Nearest-rank percentile of sorted latencies in milliseconds, or 0 if there are none
    private static double percentileMillis(List<Duration> sorted, double p) {
        if (sorted.isEmpty()) return 0;
        int rank = (int) Math.ceil(p * sorted.size()); // 1-based position in the sorted list
        return sorted.get(Math.max(rank, 1) - 1).toMillis();
    }
}
