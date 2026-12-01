package io.flowcontrol.provider;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A fake payment provider.
 * It takes roughly {@code meanLatency} to answer,
 * fails some requests, and declines some charges.
 *
 * Like a real remote provider, it keeps working on a request after the caller stops waiting,
 * remembers every request by its idempotency key, and can be asked what happened to one.
 * Close it to wait for leftover work.
 */
public class SimulatedProvider implements Provider {

    // How spread out the latencies are. Bigger means a longer tail of slow requests
    private static final double LATENCY_SPREAD = 0.35;

    private final String id;
    private final Duration meanLatency;
    private final double failureRate;
    private final double declineRate;
    private final CapacityGate gate;

    /** How the provider is doing right now: answers take latencyFactor x as long, and failureRate of charges fail. */
    public record Condition(double latencyFactor, double failureRate) {

        public Condition {
            if (!(latencyFactor > 0)) throw new IllegalArgumentException("latencyFactor must be positive");
            if (!(failureRate >= 0 && failureRate <= 1)) throw new IllegalArgumentException("failureRate must be between 0 and 1");
        }
    }

    // Changed at runtime to inject trouble; volatile, so every charge reads the latest condition
    private volatile Condition condition;

    // The provider's own record of every request, by idempotency key; a repeated key joins the existing charge
    private final Map<String, Future<ChargeResult>> calls = new ConcurrentHashMap<>();

    // The provider's side of each call runs here, so a caller giving up doesn't stop the work
    private final ExecutorService server = Executors.newVirtualThreadPerTaskExecutor();

    public SimulatedProvider(String id, Duration meanLatency, double failureRate, double declineRate,
                             CapacityGate gate) {
        this.id = id;
        this.meanLatency = meanLatency;
        this.failureRate = failureRate;
        this.declineRate = declineRate;
        this.gate = gate;
        this.condition = new Condition(1, failureRate);
    }

    // Creates a provider sized by Little's law: workers = capacity x latency, line = capacity x max queue wait
    public static SimulatedProvider withCapacity(String id, int capacityPerSecond, Duration meanLatency, double failureRate, double declineRate, Duration maxQueueWait) {

        // How many requests arrive in `time` at `ratePerSecond`, e.g. 500/s for 80 ms = 40
        CapacityGate gate = new CapacityGate(countIn(capacityPerSecond, meanLatency), countIn(capacityPerSecond, maxQueueWait), maxQueueWait);

        return new SimulatedProvider(id, meanLatency, failureRate, declineRate, gate);
    }

    // How many requests arrive in `time` at `ratePerSecond`, e.g. 500/s for 80 ms = 40
    private static int countIn(int ratePerSecond, Duration time) {
        return (int) Math.round(ratePerSecond * time.toNanos() / 1e9);
    }

    // The caller's side of a charge. Returns the outcome, a reference if it was recorded, and how long it took.
    @Override
    public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) throws InterruptedException {

        long start = System.nanoTime();

        // 1. "Send the request": a new key starts a charge, a known key joins it, unless the earlier try charged nothing
        Future<ChargeResult> call = calls.compute(idempotencyKey, (key, earlier) ->
                earlier == null || chargedNothing(earlier) ? server.submit(() -> process(amountCents)) : earlier);

        // 2. Wait for the answer, but only up to the timeout
        try {
            ChargeResult answer = call.get(timeout.toNanos(), TimeUnit.NANOSECONDS);

            // Report how long the caller waited, which includes any delay in getting the answer back
            return new ChargeResult(answer.outcome(), answer.reference(), Duration.ofNanos(System.nanoTime() - start));

        } catch (TimeoutException e) {
            // Deliberately no call.cancel(): a request that has been sent can't be taken back
            return new ChargeResult(ChargeOutcome.UNKNOWN, null, Duration.ofNanos(System.nanoTime() - start));
        } catch (ExecutionException e) {
            throw new IllegalStateException("provider " + id + " crashed", e.getCause());
        }
    }

    // What happened to the request with this key: empty if it never arrived, UNKNOWN while it's still running
    @Override
    public Optional<ChargeResult> lookup(String idempotencyKey) {
        
        // 1. Look up the call by its idempotency key
        Future<ChargeResult> call = calls.get(idempotencyKey);

        // 2. If the call is still running, return UNKNOWN; if it finished, return its result; if it never arrived, return empty
        if (call == null) {
            return Optional.empty();
        }

        // 3. If the call is still running, return UNKNOWN; if it finished, return its result; if it never arrived, return empty
        if (call.state() != Future.State.SUCCESS) {
            return Optional.of(new ChargeResult(ChargeOutcome.UNKNOWN, null, Duration.ZERO));
        }
        return Optional.of(call.resultNow());
    }

    // Inject trouble: from now on answers take latencyFactor x as long and failureRate of charges fail (charges already running keep their old condition)
    public void degrade(double latencyFactor, double failureRate) {
        condition = new Condition(latencyFactor, failureRate);
    }

    // Back to normal: the latency and failure rate it was created with
    public void recover() {
        condition = new Condition(1, failureRate);
    }

    public Condition condition() {
        return condition;
    }

    // How many requests reached it at all, retries included (one per idempotency key it saw)
    public int requestsReceived() {
        return calls.size();
    }

    // How many finished charges with this outcome are in the provider's own books
    public long countInLedger(ChargeOutcome outcome) {
        return calls.values().stream()
                .filter(call -> call.state() == Future.State.SUCCESS)
                .filter(call -> call.resultNow().outcome() == outcome)
                .count();
    }

    // Charges taken twice: every approval of a key beyond its first, across these providers (must be 0; step 44)
    public static long doubleCharges(Collection<SimulatedProvider> providers) {
        Map<String, Integer> approvals = new HashMap<>();

        // Count how many times each key was approved across all providers
        for (SimulatedProvider provider : providers) {
            provider.calls.forEach((key, call) -> {
                if (call.state() == Future.State.SUCCESS && call.resultNow().outcome() == ChargeOutcome.APPROVED) {
                    approvals.merge(key, 1, Integer::sum);
                }
            });
        }
        return approvals.values().stream().mapToLong(n -> n - 1).sum();
    }

    // Waits for any work still in progress (including calls the caller gave up on), then shuts down
    @Override
    public void close() {
        server.close();
    }

    // True if this request finished without charging anything, so the same key may be tried again
    private static boolean chargedNothing(Future<ChargeResult> call) {
        return call.state() == Future.State.SUCCESS && call.resultNow().outcome().nothingCharged();
    }

    // The provider's side of one charge. Returns the outcome and how long it took,
    // including any time spent waiting for a free worker
    private ChargeResult process(long amountCents) throws InterruptedException {

        long start = System.nanoTime();
        ThreadLocalRandom random = ThreadLocalRandom.current();
        Condition now = condition; // read once, so one charge sees one condition throughout

        // 1. Wait for a free worker, or get turned away
        if (!gate.enter()) {
            return new ChargeResult(ChargeOutcome.REJECTED, null, Duration.ofNanos(System.nanoTime() - start));
        }

        try {
            // 2. Pretend to do the work
            Thread.sleep(Duration.ofNanos((long) (randomLatency(random).toNanos() * now.latencyFactor())));

            // 3. Roll the dice for what happened.
            Duration took = Duration.ofNanos(System.nanoTime() - start);
            double roll = random.nextDouble(); // uniform between 0.0 and 1.0

            // 4. Return the result
            if (roll < now.failureRate()) {
                return new ChargeResult(ChargeOutcome.FAILED, null, took);
            }

            // 5. If it didn't fail, it either declined or approved
            String reference = id + "_" + UUID.randomUUID();
            ChargeOutcome outcome = roll < now.failureRate() + declineRate ? ChargeOutcome.DECLINED : ChargeOutcome.APPROVED;
            return new ChargeResult(outcome, reference, took);
        } finally {
            // Always give the worker back, even if the sleep was interrupted
            gate.leave();
        }
    }

    // Returns a random latency based on a log-normal distribution with the given mean and spread
    private Duration randomLatency(ThreadLocalRandom random) {
        double gaussian = random.nextGaussian(); // bell curve centred on 0
        double factor = Math.exp(LATENCY_SPREAD * gaussian - LATENCY_SPREAD * LATENCY_SPREAD / 2);

        return Duration.ofNanos((long) (meanLatency.toNanos() * factor));
    }

    // GETTERS

    @Override
    public String getId() {
        return this.id;
    }
}
