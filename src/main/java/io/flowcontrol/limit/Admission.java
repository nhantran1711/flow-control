package io.flowcontrol.limit;

import java.time.Duration;

/** The API's limits on new charges: the merchant's bucket first, then the global one; this instance's own, or shared by every instance. */
public interface Admission {

    /** Share of the global burst only checkout may spend: batch is refused while the bucket is that low, so checkout keeps the last tokens (step 44). */
    double BATCH_RESERVE = 0.2;

    /** Spends a token from the merchant's bucket, then the global one; false if either is empty (a refused merchant never spends from the global). Batch leaves the global reserve. */
    boolean tryAcquire(String merchant, Priority priority);

    /** Global tokens this charge must leave in a bucket of `burst`: the reserve for batch, none for checkout; none if the bucket is too small to keep any. */
    static double reserveFor(Priority priority, int burst) {
        return priority == Priority.BATCH ? Math.min(BATCH_RESERVE * burst, burst - 1) : 0;
    }

    /** How long until this merchant could be admitted: the longer of its own wait and the global one. */
    Duration retryAfter(String merchant);

    /** Buckets in this process: N instances admit N x the limit, unless each is given 1/N of it. */
    final class Local implements Admission {

        // Most merchants tracked at once; a flood of made-up Merchant-Ids can't grow memory past this
        private static final int MAX_TRACKED_MERCHANTS = 10_000;

        private final TokenBucket global;
        private final KeyedLimiter merchants;

        public Local(int globalPerSecond, int merchantPerSecond) {
            this.global = TokenBucket.perSecond(globalPerSecond);
            this.merchants = new KeyedLimiter(() -> TokenBucket.perSecond(merchantPerSecond), MAX_TRACKED_MERCHANTS);
        }

        @Override
        public boolean tryAcquire(String merchant, Priority priority) {
            return merchants.tryAcquire(merchant) && global.tryAcquire(Admission.reserveFor(priority, global.burst()));
        }

        @Override
        public Duration retryAfter(String merchant) {
            Duration own = merchants.timeUntilNextToken(merchant); // zero if not tracked: it would get a full bucket
            Duration shared = global.timeUntilNextToken();
            return own.compareTo(shared) > 0 ? own : shared;
        }
    }
}
