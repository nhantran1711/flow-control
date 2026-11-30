package io.flowcontrol.provider;

import io.flowcontrol.limit.CircuitBreaker;
import io.flowcontrol.limit.PacedQueue;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.limit.TokenBucket;
import java.time.Duration;
import java.util.Optional;

/** What the engine needs from a payment provider; lets wrappers such as a rate limit stand in for the real one. */
public interface Provider extends AutoCloseable {

    String getId();

    /** Charges once per idempotency key, waiting up to the timeout; UNKNOWN if no answer came in time. */
    ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) throws InterruptedException;

    /** The same, with how urgent it is; only providers that queue use the priority, the rest ignore it. */
    default ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout, Priority priority) throws InterruptedException {
        return charge(idempotencyKey, amountCents, timeout);
    }

    /** What happened to the request with this key: empty if it never arrived, UNKNOWN while it's still running. */
    Optional<ChargeResult> lookup(String idempotencyKey);

    @Override
    void close();

    /** A live snapshot of a provider's health, for routers: requests in flight and waiting in our queue, smoothed latency and error rate. */
    record Stats(int inFlight, int queued, boolean full, Duration latency, double errorRate, long samples, long congestion) {

        // Before anything is measured: nothing in flight or queued, not full, and no latency or error rate known yet
        public static final Stats NONE = new Stats(0, 0, false, Duration.ZERO, 0, 0, 0);

        // The same numbers as seen through a queue in front: its waiting requests are load too, and a full queue refuses
        public Stats plusQueue(int waiting, boolean queueFull) {
            return new Stats(inFlight, queued + waiting, full || queueFull, latency, errorRate, samples, congestion);
        }
    }

    // What's been measured about this provider; NONE unless a MeasuredProvider is somewhere in the stack
    default Stats stats() {
        return Stats.NONE;
    }

    // The token bucket that limits this provider's rate, if there is one in the stack, so a controller can adjust it
    default Optional<TokenBucket> rateLimit() {
        return Optional.empty();
    }

    // Wraps this provider so it measures every charge sent through it
    default Provider measured() {
        return new MeasuredProvider(this);
    }

    // Wraps this provider so charges over the bucket's rate are refused here and never sent
    default Provider limitedBy(TokenBucket bucket) {
        return new RateLimited(this, new PacedQueue(bucket, 0), Duration.ZERO);
    }

    // Limits this provider to a rate, allowing a burst of 100 ms worth of requests; excess is refused at once
    default Provider limitedTo(int perSecond) {
        return limitedBy(TokenBucket.perSecond(perSecond));
    }

    // Limits this provider to a rate, but lets excess wait in line while it can still finish (serviceTime) before the timeout
    default Provider queuedTo(int perSecond, Duration timeout, Duration serviceTime) {
        Duration slack = timeout.minus(serviceTime); // the longest a request can wait and still be worth sending
        int maxQueued = slack.isPositive() ? (int) Math.round(perSecond * slack.toNanos() / 1e9) : 0; // more would expire anyway
        Duration headStart = slack.isPositive() ? slack.dividedBy(2) : Duration.ZERO; // batch keeps half its slack once it can't be overtaken
        return new RateLimited(this, new PacedQueue(TokenBucket.perSecond(perSecond), maxQueued, headStart), serviceTime);
    }

    // Puts a circuit breaker in front: while it's open, charges are refused here, and the provider reports itself full
    default Provider guardedBy(CircuitBreaker breaker) {
        return new Guarded(this, breaker);
    }

    // The breaker used for real providers: over the last 20 charges (at least 10), half failing opens it for 500 ms, then 3 trials
    default Provider guarded() {
        return guarded(null);
    }

    // The same, as one of a group of providers whose breakers never all open at once
    default Provider guarded(CircuitBreaker.Group group) {
        return guardedBy(new CircuitBreaker(20, 10, 0.5, Duration.ofMillis(500), 3, System::nanoTime, group));
    }

    /** A decorator: waits its turn in the queue first; a charge refused or expired there is REJECTED and charged nothing. */
    record RateLimited(Provider delegate, PacedQueue queue, Duration serviceTime) implements Provider {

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
            long start = System.nanoTime();

            // After this moment the charge couldn't finish before the caller gives up, so sending it would only make an UNKNOWN
            long deadline = start + timeout.toNanos() - serviceTime.toNanos();
            if (!queue.await(deadline, priority)) {
                return new ChargeResult(ChargeOutcome.REJECTED, null, since(start)); // never sent, so safe to retry
            }

            // Only the time left is passed on, so the caller never waits longer than its timeout in total
            ChargeResult answer = delegate.charge(idempotencyKey, amountCents, timeout.minusNanos(System.nanoTime() - start));
            return new ChargeResult(answer.outcome(), answer.reference(), since(start)); // the caller's wait includes the line
        }

        private static Duration since(long startNanos) {
            return Duration.ofNanos(System.nanoTime() - startNanos);
        }

        // Lookups aren't charges, so they never spend a token
        @Override
        public Optional<ChargeResult> lookup(String idempotencyKey) {
            return delegate.lookup(idempotencyKey);
        }

        // The numbers come from the provider underneath, plus whoever is waiting in this queue: they're load too
        @Override
        public Stats stats() {
            return delegate.stats().plusQueue(queue.queued(), queue.full());
        }

        @Override
        public Optional<TokenBucket> rateLimit() {
            return Optional.of(queue.bucket());
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /** A decorator with a circuit breaker: FAILED, UNKNOWN or a crash count against the provider; REJECTED counts for nothing. */
    record Guarded(Provider delegate, CircuitBreaker breaker) implements Provider {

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
            Optional<CircuitBreaker.Permit> permit = breaker.tryAcquire();
            
            // The breaker is open: the provider is refusing, so the charge is never sent and nothing is charged
            if (permit.isEmpty()) {
                return new ChargeResult(ChargeOutcome.REJECTED, null, Duration.ZERO); // breaker open: never sent, so another provider may take it
            }

            ChargeResult result;
            try {
                result = delegate.charge(idempotencyKey, amountCents, timeout, priority);
            } catch (InterruptedException e) {
                permit.get().cancel(); // we gave up, which says nothing about the provider
                throw e;
            } catch (RuntimeException e) {
                permit.get().failure();
                throw e;
            }

            // The provider answered, so the breaker can learn from it: FAILED and UNKNOWN count as failures, APPROVED and DECLINED as successes, REJECTED and THROTTLED as nothing
            switch (result.outcome()) {
                case FAILED, UNKNOWN -> permit.get().failure();       // broken, or didn't answer in time
                case APPROVED, DECLINED -> permit.get().success();    // it answered properly (a decline is the bank's answer)
                case REJECTED, THROTTLED -> permit.get().cancel();    // a capacity answer: no news about its health
            }
            return result;
        }

        // Lookups aren't charges and never pass through the breaker: an UNKNOWN must always be resolvable
        @Override
        public Optional<ChargeResult> lookup(String idempotencyKey) {
            return delegate.lookup(idempotencyKey);
        }

        // While refusing, the provider looks full, so routers and spillover go elsewhere without trying it
        @Override
        public Stats stats() {
            return delegate.stats().plusQueue(0, breaker.refusing());
        }

        @Override
        public Optional<TokenBucket> rateLimit() {
            return delegate.rateLimit();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
