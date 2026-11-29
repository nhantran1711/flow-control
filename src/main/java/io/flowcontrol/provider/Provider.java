package io.flowcontrol.provider;

import io.flowcontrol.limit.TokenBucket;
import java.time.Duration;
import java.util.Optional;

/** What the engine needs from a payment provider; lets wrappers such as a rate limit stand in for the real one. */
public interface Provider extends AutoCloseable {

    String getId();

    /** Charges once per idempotency key, waiting up to the timeout; UNKNOWN if no answer came in time. */
    ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) throws InterruptedException;

    /** What happened to the request with this key: empty if it never arrived, UNKNOWN while it's still running. */
    Optional<ChargeResult> lookup(String idempotencyKey);

    @Override
    void close();

    // Wraps this provider so charges over the bucket's rate are refused here and never sent
    default Provider limitedBy(TokenBucket bucket) {
        return new RateLimited(this, bucket);
    }

    // Limits this provider to a rate, allowing a burst of 100 ms worth of requests
    default Provider limitedTo(int perSecond) {
        return limitedBy(new TokenBucket(perSecond, Math.max(1, perSecond / 10)));
    }

    /** A decorator: same interface, but checks the bucket first; a refused charge is REJECTED and charged nothing. */
    record RateLimited(Provider delegate, TokenBucket bucket) implements Provider {

        @Override
        public String getId() {
            return delegate.getId();
        }

        @Override
        public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) throws InterruptedException {
            if (!bucket.tryAcquire()) {
                return new ChargeResult(ChargeOutcome.REJECTED, null, Duration.ZERO); // never sent, so safe to retry
            }
            return delegate.charge(idempotencyKey, amountCents, timeout);
        }

        // Lookups aren't charges, so they never spend a token
        @Override
        public Optional<ChargeResult> lookup(String idempotencyKey) {
            return delegate.lookup(idempotencyKey);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
