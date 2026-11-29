package io.flowcontrol.limit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.Test;

class KeyedLimiterTest {

    private final AtomicLong now = new AtomicLong(); // fake clock shared by every bucket

    // 10 per second with a burst of 1, so each key gets one request, then one more every 100 ms
    private KeyedLimiter limiter(int maxKeys) {
        return new KeyedLimiter(() -> new TokenBucket(10, 1, now::get), maxKeys);
    }

    // Each key has its own bucket: one merchant using up its share doesn't touch another's
    @Test
    void eachKeyHasItsOwnLimit() {
        KeyedLimiter limiter = limiter(100);

        assertTrue(limiter.tryAcquire("noisy"));
        assertFalse(limiter.tryAcquire("noisy"));
        assertTrue(limiter.tryAcquire("quiet"));
    }

    // When the map is full, buckets that have refilled are dropped to make room, and nothing is lost by it
    @Test
    void fullBucketsAreEvictedToMakeRoom() {
        KeyedLimiter limiter = limiter(2);
        limiter.tryAcquire("a");
        limiter.tryAcquire("b");
        advance(100); // a and b refill completely

        assertTrue(limiter.tryAcquire("c"));
        assertEquals(1, limiter.trackedKeys(), "a and b were full, so only c is left");
        assertTrue(limiter.tryAcquire("a"), "a comes back with a fresh bucket, exactly as if it had been kept");
    }

    // If every tracked key is still busy, a new key is refused rather than letting memory grow
    @Test
    void newKeyIsRefusedWhenEveryTrackedKeyIsBusy() {
        KeyedLimiter limiter = limiter(2);
        limiter.tryAcquire("a");
        limiter.tryAcquire("b");

        assertFalse(limiter.tryAcquire("c"));
        assertEquals(2, limiter.trackedKeys());

        advance(100);
        assertTrue(limiter.tryAcquire("c"), "once a and b refill there's room again");
    }

    // A key already tracked is never refused because of the cap, only by its own bucket
    @Test
    void trackedKeysAreNotAffectedByTheCap() {
        KeyedLimiter limiter = limiter(1);
        limiter.tryAcquire("a");
        advance(100);

        assertTrue(limiter.tryAcquire("a"));
    }

    // Retry-After is per key: the busy key waits, an untracked key could go now
    @Test
    void reportsTheWaitPerKey() {
        KeyedLimiter limiter = limiter(100);
        limiter.tryAcquire("a");

        assertEquals(Duration.ofMillis(100), limiter.timeUntilNextToken("a"));
        assertEquals(Duration.ZERO, limiter.timeUntilNextToken("never-seen"));
    }

    // Many threads on one key can't spend more than its bucket holds
    @Test
    void neverGrantsMoreThanTheBucketHoldsUnderConcurrency() {
        KeyedLimiter limiter = new KeyedLimiter(() -> new TokenBucket(1, 100, now::get), 10);
        LongAdder granted = new LongAdder();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 5_000; i++) {
                executor.submit(() -> { if (limiter.tryAcquire("m1")) granted.increment(); });
            }
        }
        assertEquals(100, granted.sum());
    }

    // A cap below one key could never track anyone, so it's a config error
    @Test
    void rejectsImpossibleCap() {
        assertThrows(IllegalArgumentException.class, () -> limiter(0));
    }

    private void advance(long millis) {
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
}
