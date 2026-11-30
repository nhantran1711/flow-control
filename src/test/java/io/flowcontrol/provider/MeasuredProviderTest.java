package io.flowcontrol.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.flowcontrol.limit.TokenBucket;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class MeasuredProviderTest {

    private final ScriptedProvider real = new ScriptedProvider();
    private final MeasuredProvider measured = new MeasuredProvider(real);

    // Before any charge there's nothing to report
    @Test
    void startsWithNoMeasurements() {
        assertEquals(Provider.Stats.NONE, measured.stats());
    }

    // The first latency starts the average, so a new provider doesn't look instant
    @Test
    void firstSampleStartsTheAverage() throws InterruptedException {
        real.answer(ChargeOutcome.APPROVED, 80);
        charge();

        assertEquals(Duration.ofMillis(80), measured.stats().latency());
        assertEquals(1, measured.stats().samples());
    }

    // Each new sample moves the average 5% of the way towards it
    @Test
    void latencyIsAMovingAverage() throws InterruptedException {
        real.answer(ChargeOutcome.APPROVED, 100);
        real.answer(ChargeOutcome.APPROVED, 300);
        charge();
        charge();

        assertEquals(110, measured.stats().latency().toMillis()); // 100 + 0.05 x (300 - 100)
    }

    // A provider that slows down shows it within a few dozen charges, not instantly and not never
    @Test
    void averageFollowsASlowdown() throws InterruptedException {
        for (int i = 0; i < 20; i++) real.answer(ChargeOutcome.APPROVED, 100);
        for (int i = 0; i < 60; i++) real.answer(ChargeOutcome.APPROVED, 400);
        for (int i = 0; i < 20; i++) charge();

        for (int i = 0; i < 10; i++) charge();
        long afterTen = measured.stats().latency().toMillis();
        for (int i = 0; i < 50; i++) charge();
        long afterSixty = measured.stats().latency().toMillis();

        assertTrue(afterTen > 150 && afterTen < 250, "partway after 10 slow charges, was " + afterTen);
        assertTrue(afterSixty > 380, "nearly there after 60, was " + afterSixty);
    }

    // FAILED, REJECTED and UNKNOWN are the provider's fault; DECLINED is the bank's answer, so it isn't an error
    @Test
    void onlyProviderFaultsCountAsErrors() {
        assertTrue(MeasuredProvider.isError(ChargeOutcome.FAILED));
        assertTrue(MeasuredProvider.isError(ChargeOutcome.REJECTED));
        assertTrue(MeasuredProvider.isError(ChargeOutcome.UNKNOWN));
        assertEquals(false, MeasuredProvider.isError(ChargeOutcome.DECLINED));
        assertEquals(false, MeasuredProvider.isError(ChargeOutcome.APPROVED));
    }

    // The error rate rises with failures and falls again as the provider recovers
    @Test
    void errorRateRisesAndRecovers() throws InterruptedException {
        real.answer(ChargeOutcome.FAILED, 10);
        for (int i = 0; i < 40; i++) real.answer(ChargeOutcome.APPROVED, 10);
        charge();
        assertEquals(1.0, measured.stats().errorRate(), 1e-9);

        for (int i = 0; i < 40; i++) charge();
        assertTrue(measured.stats().errorRate() < 0.15, "0.95^40 ≈ 0.13, was " + measured.stats().errorRate());
    }

    // A call that throws counts as an error and still leaves the in-flight count right
    @Test
    void crashCountsAsErrorAndIsNoLongerInFlight() {
        real.crashNext = true;

        assertThrows(IllegalStateException.class, this::charge);
        assertEquals(1.0, measured.stats().errorRate(), 1e-9);
        assertEquals(0, measured.stats().inFlight());
    }

    // While charges are at the provider they count as in flight, and stop counting when they return
    @Test
    void countsChargesInFlight() throws Exception {
        real.hold = new CountDownLatch(1);
        for (int i = 0; i < 3; i++) real.answer(ChargeOutcome.APPROVED, 10);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<ChargeResult>> calls = List.of(executor.submit(this::charge), executor.submit(this::charge), executor.submit(this::charge));
            awaitInFlight(3);
            real.hold.countDown();
            for (Future<ChargeResult> call : calls) call.get(1, TimeUnit.SECONDS);
        }
        assertEquals(0, measured.stats().inFlight());
    }

    // Lookups aren't charges, so they leave the numbers alone
    @Test
    void lookupsAreNotMeasured() {
        measured.lookup("k");

        assertEquals(Provider.Stats.NONE, measured.stats());
    }

    // A rate limit on top passes the measurements through, so a router sees them through any number of wrappers
    @Test
    void statsPassThroughARateLimit() throws InterruptedException {
        Provider limited = measured.limitedBy(new TokenBucket(100, 10));
        real.answer(ChargeOutcome.APPROVED, 80);
        limited.charge("k", 1_000, Duration.ofSeconds(1));

        assertEquals(measured.stats(), limited.stats());
        assertSame(Provider.Stats.NONE, real.limitedTo(10).stats(), "nothing measured without a MeasuredProvider");
    }

    private ChargeResult charge() throws InterruptedException {
        return measured.charge("k", 1_000, Duration.ofSeconds(1));
    }

    private void awaitInFlight(int count) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (measured.stats().inFlight() != count) {
            assertTrue(System.nanoTime() < deadline, "never reached " + count + " in flight");
            Thread.onSpinWait();
        }
    }

    // A provider that answers with scripted outcomes and latencies, and can hold calls open or crash
    private static final class ScriptedProvider implements Provider {

        private final Queue<ChargeResult> answers = new ArrayDeque<>();
        private volatile CountDownLatch hold;
        private volatile boolean crashNext;

        void answer(ChargeOutcome outcome, long latencyMs) {
            String reference = outcome == ChargeOutcome.APPROVED || outcome == ChargeOutcome.DECLINED ? "ref" : null;
            answers.add(new ChargeResult(outcome, reference, Duration.ofMillis(latencyMs)));
        }

        @Override
        public String getId() {
            return "scripted";
        }

        @Override
        public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) throws InterruptedException {
            if (crashNext) {
                throw new IllegalStateException("provider crashed");
            }
            if (hold != null) {
                hold.await();
            }
            synchronized (this) {
                return answers.remove();
            }
        }

        @Override
        public Optional<ChargeResult> lookup(String idempotencyKey) {
            return Optional.empty();
        }

        @Override
        public void close() {}
    }
}
