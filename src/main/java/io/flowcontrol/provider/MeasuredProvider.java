package io.flowcontrol.provider;

import io.flowcontrol.limit.Priority;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/** A decorator that measures every charge it passes on: requests in flight, and moving averages of latency and errors. */
public class MeasuredProvider implements Provider {

    // Weight of each new sample in the moving averages: about the last 1 / 0.05 = 20 charges count
    static final double SMOOTHING = 0.05;
    // Old evidence fades with time too: a sample after a gap t weighs at least 1 - e^(-t / MEMORY), so few samples still move the average (step 43)
    static final Duration MEMORY = Duration.ofSeconds(1);

    private final Provider delegate;
    private final LongSupplier clock;
    private final AtomicLong lastSample;
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicLong samples = new AtomicLong();
    private final AtomicLong congestion = new AtomicLong(); // charges that timed out or the provider refused: signs of overload

    // Moving averages stored as the bits of a double, so they can be updated with compare-and-set instead of a lock
    private final AtomicLong latencyNanos = new AtomicLong(Double.doubleToLongBits(Double.NaN));
    private final AtomicLong errorRate = new AtomicLong(Double.doubleToLongBits(Double.NaN));

    public MeasuredProvider(Provider delegate) {
        this(delegate, System::nanoTime);
    }

    MeasuredProvider(Provider delegate, LongSupplier clock) {
        this.delegate = delegate;
        this.clock = clock;
        this.lastSample = new AtomicLong(clock.getAsLong());
    }

    @Override
    public String getId() {
        return delegate.getId();
    }

    @Override
    public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) throws InterruptedException {
        return charge(idempotencyKey, amountCents, timeout, Priority.INTERACTIVE);
    }

    @Override
    public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout, Priority priority) throws InterruptedException {
        inFlight.incrementAndGet();
        boolean recorded = false;
        try {
            ChargeResult result = delegate.charge(idempotencyKey, amountCents, timeout, priority);
            record(result.latency(), isError(result.outcome()));
            if (result.outcome() == ChargeOutcome.UNKNOWN || result.outcome() == ChargeOutcome.REJECTED) {
                congestion.incrementAndGet();
            }
            recorded = true;
            return result;
        } finally {
            if (!recorded) {
                record(null, true); // the call blew up: count it as an error, with no latency to learn from
            }
            inFlight.decrementAndGet();
        }
    }

    // Lookups aren't charges, so they don't count towards the provider's health
    @Override
    public Optional<ChargeResult> lookup(String idempotencyKey) {
        return delegate.lookup(idempotencyKey);
    }

    @Override
    public Stats stats() {
        double latency = Double.longBitsToDouble(latencyNanos.get());
        double errors = Double.longBitsToDouble(errorRate.get());
        return new Stats(inFlight.get(), 0, false,
                Double.isNaN(latency) ? Duration.ZERO : Duration.ofNanos((long) latency),
                Double.isNaN(errors) ? 0 : errors,
                samples.get(),
                congestion.get());
    }

    @Override
    public void close() {
        delegate.close();
    }

    // The provider failed us: it broke (FAILED), was too busy (REJECTED), or didn't answer in time (UNKNOWN). Declines are the bank's answer, not the provider's fault
    static boolean isError(ChargeOutcome outcome) {
        return outcome == ChargeOutcome.FAILED || outcome == ChargeOutcome.REJECTED || outcome == ChargeOutcome.UNKNOWN;
    }

    private void record(Duration latency, boolean error) {
        long now = clock.getAsLong();
        double weight = Math.max(SMOOTHING, 1 - Math.exp(-(now - lastSample.getAndSet(now)) / (double) MEMORY.toNanos()));
        
        // Update the moving averages with the new sample, weighted by how long it's been since the last sample. If the provider is idle, the averages will fade towards NaN (no evidence) over time
        if (latency != null) {
            addSample(latencyNanos, latency.toNanos(), weight);
        }

        addSample(errorRate, error ? 1 : 0, weight);
        samples.incrementAndGet();
    }

    // EWMA: average += weight x (sample - average); the first sample starts the average. Retried until no other thread got in between
    private static void addSample(AtomicLong average, double sample, double weight) {
        average.updateAndGet(bits -> {
            double current = Double.longBitsToDouble(bits);
            double next = Double.isNaN(current) ? sample : current + weight * (sample - current);
            
            return Double.doubleToLongBits(next);
        });
    }
}
