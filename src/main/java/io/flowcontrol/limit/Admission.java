package io.flowcontrol.limit;

import java.time.Duration;

/** The API's limits on new charges: the merchant's bucket first, then the global one; this instance's own, or shared by every instance. */
public interface Admission {

    /** Spends a token from the merchant's bucket, then the global one; false if either is empty (a refused merchant never spends from the global). */
    boolean tryAcquire(String merchant);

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
        public boolean tryAcquire(String merchant) {
            return merchants.tryAcquire(merchant) && global.tryAcquire();
        }

        @Override
        public Duration retryAfter(String merchant) {
            Duration own = merchants.timeUntilNextToken(merchant); // zero if not tracked: it would get a full bucket
            Duration shared = global.timeUntilNextToken();
            return own.compareTo(shared) > 0 ? own : shared;
        }
    }
}
