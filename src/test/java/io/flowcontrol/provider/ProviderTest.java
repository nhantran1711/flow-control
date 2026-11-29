package io.flowcontrol.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.flowcontrol.limit.TokenBucket;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class ProviderTest {

    private final AtomicLong now = new AtomicLong(); // fake clock for the bucket
    private final CountingProvider real = new CountingProvider();
    private final Provider limited = real.limitedBy(new TokenBucket(10, 2, now::get));

    // Within the limit, charges pass straight through to the real provider
    @Test
    void chargesWithinTheLimitAreSent() throws InterruptedException {
        assertEquals(ChargeOutcome.APPROVED, limited.charge("k1", 1_000, Duration.ofSeconds(1)).outcome());
        assertEquals(ChargeOutcome.APPROVED, limited.charge("k2", 1_000, Duration.ofSeconds(1)).outcome());
        assertEquals(2, real.charges);
    }

    // Over the limit, the charge is REJECTED here and never reaches the provider, so nothing can be charged
    @Test
    void chargesOverTheLimitAreRejectedWithoutBeingSent() throws InterruptedException {
        limited.charge("k1", 1_000, Duration.ofSeconds(1));
        limited.charge("k2", 1_000, Duration.ofSeconds(1));

        ChargeResult third = limited.charge("k3", 1_000, Duration.ofSeconds(1));

        assertEquals(ChargeOutcome.REJECTED, third.outcome());
        assertTrue(third.outcome().nothingCharged());
        assertEquals(2, real.charges);
        assertTrue(limited.lookup("k3").isEmpty(), "the provider never heard of it");
    }

    // Once the bucket refills, charges are sent again
    @Test
    void chargesAreSentAgainAfterRefill() throws InterruptedException {
        limited.charge("k1", 1_000, Duration.ofSeconds(1));
        limited.charge("k2", 1_000, Duration.ofSeconds(1));
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(100)); // one token at 10/s

        assertEquals(ChargeOutcome.APPROVED, limited.charge("k3", 1_000, Duration.ofSeconds(1)).outcome());
        assertEquals(3, real.charges);
    }

    // Lookups aren't charges, so they never spend a token and always reach the provider
    @Test
    void lookupsAreNeverLimited() throws InterruptedException {
        for (int i = 0; i < 10; i++) {
            limited.lookup("k1");
        }
        assertEquals(ChargeOutcome.APPROVED, limited.charge("k1", 1_000, Duration.ofSeconds(1)).outcome());
        assertEquals(ChargeOutcome.APPROVED, limited.lookup("k1").orElseThrow().outcome());
        assertEquals("counting", limited.getId());
    }

    // A provider that approves everything at once, remembers keys, and counts charges
    private static final class CountingProvider implements Provider {

        private final Map<String, ChargeResult> seen = new ConcurrentHashMap<>();
        private int charges = 0;

        @Override
        public String getId() {
            return "counting";
        }

        @Override
        public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) {
            charges++;
            return seen.computeIfAbsent(idempotencyKey, k -> new ChargeResult(ChargeOutcome.APPROVED, "ref-" + k, Duration.ZERO));
        }

        @Override
        public Optional<ChargeResult> lookup(String idempotencyKey) {
            return Optional.ofNullable(seen.get(idempotencyKey));
        }

        @Override
        public void close() {}
    }
}
