package io.flowcontrol.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.flowcontrol.limit.CircuitBreaker;
import io.flowcontrol.limit.PacedQueue;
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

    // Queued (real clock, a token every 50 ms): a charge that can't still finish in time is dropped in line, never sent
    @Test
    void queuedChargeThatCanNoLongerFinishIsDropped() throws InterruptedException {
        Provider queued = new Provider.RateLimited(real, new PacedQueue(new TokenBucket(20, 1), 5), Duration.ofMillis(980));
        queued.charge("k1", 1_000, Duration.ofSeconds(1)); // spends the only token

        ChargeResult late = queued.charge("k2", 1_000, Duration.ofSeconds(1)); // 1 s - 980 ms leaves 20 ms; the token is 50 ms away

        assertEquals(ChargeOutcome.REJECTED, late.outcome());
        assertEquals(1, real.charges, "never sent");
        assertTrue(late.latency().toMillis() >= 20, "it waited in line until its deadline");
    }

    // Queued: a charge that waited is sent with only the time it has left, and the caller's latency includes the wait
    @Test
    void queuedChargeGetsOnlyTheTimeLeft() throws InterruptedException {
        Provider queued = new Provider.RateLimited(real, new PacedQueue(new TokenBucket(20, 1), 5), Duration.ZERO);
        queued.charge("k1", 1_000, Duration.ofSeconds(1));

        ChargeResult waited = queued.charge("k2", 1_000, Duration.ofSeconds(1));

        assertEquals(ChargeOutcome.APPROVED, waited.outcome());
        assertTrue(waited.latency().toMillis() >= 40, "about 50 ms in line, was " + waited.latency().toMillis());
        assertTrue(real.lastTimeout.toMillis() <= 960, "the provider got the 1 s minus the wait, was " + real.lastTimeout.toMillis());
    }

    // queuedTo sizes the line from the slack: with no time to spare there's no line, so excess is refused at once
    @Test
    void queuedToWithNoSlackRefusesAtOnce() throws InterruptedException {
        Provider noSlack = real.queuedTo(10, Duration.ofMillis(100), Duration.ofMillis(100)); // burst 1
        noSlack.charge("k1", 1_000, Duration.ofMillis(100));

        long start = System.nanoTime();
        assertEquals(ChargeOutcome.REJECTED, noSlack.charge("k2", 1_000, Duration.ofMillis(100)).outcome());
        assertTrue(System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(50), "refused without waiting");
    }

    // Breaker: over the last 4 charges (at least 4), half failing opens it for 1 s on the fake clock, then 1 trial
    private final CircuitBreaker breaker = new CircuitBreaker(4, 4, 0.5, Duration.ofSeconds(1), 1, now::get);
    private final Provider guarded = real.guardedBy(breaker);

    // Healthy charges pass straight through the breaker
    @Test
    void closedBreakerPassesChargesThrough() throws InterruptedException {
        assertEquals(ChargeOutcome.APPROVED, guarded.charge("k1", 1_000, Duration.ofSeconds(1)).outcome());
        assertEquals(1, real.charges);
        assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
    }

    // Enough failures open it; then charges are refused here as REJECTED and never sent
    @Test
    void failuresOpenTheBreakerAndChargesStopBeingSent() throws InterruptedException {
        real.answer = ChargeOutcome.FAILED;
        for (int i = 0; i < 4; i++) guarded.charge("f" + i, 1_000, Duration.ofSeconds(1));
        assertEquals(CircuitBreaker.State.OPEN, breaker.state());

        ChargeResult refused = guarded.charge("next", 1_000, Duration.ofSeconds(1));
        assertEquals(ChargeOutcome.REJECTED, refused.outcome());
        assertEquals(4, real.charges, "the refused charge was never sent");
        assertTrue(guarded.stats().full(), "routers see it as full while open");
    }

    // A provider that stops answering is the worst kind of down: UNKNOWNs count as failures
    @Test
    void unknownsOpenTheBreaker() throws InterruptedException {
        real.answer = ChargeOutcome.UNKNOWN;
        for (int i = 0; i < 4; i++) guarded.charge("u" + i, 1_000, Duration.ofSeconds(1));

        assertEquals(CircuitBreaker.State.OPEN, breaker.state());
    }

    // A busy provider isn't broken: REJECTED (and declines) never open the breaker
    @Test
    void capacityRefusalsAndDeclinesDontOpenIt() throws InterruptedException {
        real.answer = ChargeOutcome.REJECTED;
        for (int i = 0; i < 10; i++) guarded.charge("r" + i, 1_000, Duration.ofSeconds(1));
        real.answer = ChargeOutcome.DECLINED;
        for (int i = 0; i < 10; i++) guarded.charge("d" + i, 1_000, Duration.ofSeconds(1));

        assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
    }

    // A crash counts against the provider too
    @Test
    void crashesOpenTheBreaker() {
        real.crash = true;
        for (int i = 0; i < 4; i++) {
            int n = i;
            assertThrows(IllegalStateException.class, () -> guarded.charge("c" + n, 1_000, Duration.ofSeconds(1)));
        }
        assertEquals(CircuitBreaker.State.OPEN, breaker.state());
    }

    // After the cool-down a trial charge goes through; if it succeeds the breaker closes and charges flow again
    @Test
    void recoversThroughATrial() throws InterruptedException {
        real.answer = ChargeOutcome.FAILED;
        for (int i = 0; i < 4; i++) guarded.charge("f" + i, 1_000, Duration.ofSeconds(1));
        real.answer = ChargeOutcome.APPROVED;
        now.addAndGet(TimeUnit.SECONDS.toNanos(1));

        assertEquals(ChargeOutcome.APPROVED, guarded.charge("trial", 1_000, Duration.ofSeconds(1)).outcome());
        assertEquals(CircuitBreaker.State.CLOSED, breaker.state());
        assertFalse(guarded.stats().full());
    }

    // Lookups bypass the breaker: an UNKNOWN must stay resolvable even while the provider is cut off
    @Test
    void lookupsWorkWhileOpen() throws InterruptedException {
        real.answer = ChargeOutcome.APPROVED;
        guarded.charge("paid", 1_000, Duration.ofSeconds(1));
        real.answer = ChargeOutcome.FAILED;
        for (int i = 0; i < 4; i++) guarded.charge("f" + i, 1_000, Duration.ofSeconds(1));

        assertEquals(ChargeOutcome.APPROVED, guarded.lookup("paid").orElseThrow().outcome());
    }

    // A provider that approves everything at once, remembers keys, and counts charges
    private static final class CountingProvider implements Provider {

        private final Map<String, ChargeResult> seen = new ConcurrentHashMap<>();
        private int charges = 0;
        private Duration lastTimeout; // the timeout the wrapper passed on
        private ChargeOutcome answer = ChargeOutcome.APPROVED; // what new charges get
        private boolean crash = false;

        @Override
        public String getId() {
            return "counting";
        }

        @Override
        public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) {
            charges++;
            lastTimeout = timeout;
            if (crash) {
                throw new IllegalStateException("provider crashed");
            }
            boolean recorded = answer == ChargeOutcome.APPROVED || answer == ChargeOutcome.DECLINED;
            return seen.computeIfAbsent(idempotencyKey, k -> new ChargeResult(answer, recorded ? "ref-" + k : null, Duration.ZERO));
        }

        @Override
        public Optional<ChargeResult> lookup(String idempotencyKey) {
            return Optional.ofNullable(seen.get(idempotencyKey));
        }

        @Override
        public void close() {}
    }
}
