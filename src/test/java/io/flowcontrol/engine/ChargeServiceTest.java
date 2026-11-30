package io.flowcontrol.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.flowcontrol.FlowControlConfig;
import io.flowcontrol.FlowControlConfig.ProviderSpec;
import io.flowcontrol.FlowControlConfig.Reconcile;
import io.flowcontrol.FlowControlConfig.Retry;
import io.flowcontrol.FlowControlConfig.Settings;
import io.flowcontrol.engine.ChargeService.Charge;
import io.flowcontrol.engine.ChargeService.IdempotencyConflict;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.provider.CapacityGate;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ChargeServiceTest {

    private static final String MERCHANT = "merchant-1";
    private static final String KEY = "key-1";
    private static final long AMOUNT = 1_000;

    private final FakeProvider provider = new FakeProvider();
    private final ChargeService service = new ChargeService(() -> provider, settings(1_000, 1_000));

    @AfterEach
    void closeProvider() {
        provider.close();
    }

    // An approved charge is stored, so a retry gets the same answer and the provider isn't charged twice
    @Test
    void approvedChargeIsReplayedWithoutChargingAgain() throws InterruptedException {
        provider.answers(approved("ref-1"));

        Charge first = service.charge(MERCHANT, KEY, AMOUNT);
        Charge retry = service.charge(MERCHANT, KEY, AMOUNT);

        assertEquals(ChargeOutcome.APPROVED, first.outcome());
        assertFalse(first.replayed());
        assertEquals("ref-1", retry.reference());
        assertTrue(retry.replayed());
        assertEquals(1, provider.charges);
    }

    // A decline is final too, so a retry replays it instead of trying the card again
    @Test
    void declinedChargeIsReplayedWithoutChargingAgain() throws InterruptedException {
        provider.answers(result(ChargeOutcome.DECLINED, "ref-1"));

        service.charge(MERCHANT, KEY, AMOUNT);
        Charge retry = service.charge(MERCHANT, KEY, AMOUNT);

        assertEquals(ChargeOutcome.DECLINED, retry.outcome());
        assertTrue(retry.replayed());
        assertEquals(1, provider.charges);
    }

    // Reusing a key for a different amount is a client bug, refused as DIFFERENT_REQUEST (HTTP 422)
    @Test
    void sameKeyWithDifferentAmountIsRefused() throws InterruptedException {
        provider.answers(approved("ref-1"));
        service.charge(MERCHANT, KEY, AMOUNT);

        IdempotencyConflict e = assertThrows(IdempotencyConflict.class, () -> service.charge(MERCHANT, KEY, AMOUNT + 1));

        assertEquals(IdempotencyConflict.Reason.DIFFERENT_REQUEST, e.reason());
        assertEquals(1, provider.charges);
    }

    // A second request while the first is still at the provider is refused as IN_PROGRESS (HTTP 409)
    @Test
    void sameKeyWhileFirstIsStillRunningIsRefused() throws Exception {
        CountDownLatch atProvider = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        provider.answers(() -> {
            atProvider.countDown();
            release.await(); // hold the first charge open until the test lets it finish
            return approved("ref-1").call();
        });

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Charge> first = executor.submit(() -> service.charge(MERCHANT, KEY, AMOUNT));
            assertTrue(atProvider.await(5, TimeUnit.SECONDS), "first charge never reached the provider");

            IdempotencyConflict e = assertThrows(IdempotencyConflict.class, () -> service.charge(MERCHANT, KEY, AMOUNT));
            assertEquals(IdempotencyConflict.Reason.IN_PROGRESS, e.reason());

            release.countDown();
            assertEquals(ChargeOutcome.APPROVED, first.get(5, TimeUnit.SECONDS).outcome());
        }
        assertEquals(1, provider.charges);
    }

    // FAILED charged nothing, so the key is freed and the retry is a real second attempt
    @Test
    void nothingChargedFreesTheKeyForARealRetry() throws InterruptedException {
        provider.answers(result(ChargeOutcome.FAILED, null), approved("ref-2"));

        assertEquals(ChargeOutcome.FAILED, service.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertTrue(service.status(MERCHANT, KEY).isEmpty(), "key should be free after nothing was charged");

        Charge retry = service.charge(MERCHANT, KEY, AMOUNT);
        assertEquals("ref-2", retry.reference());
        assertFalse(retry.replayed());
        assertEquals(2, provider.charges);
    }

    // A retry after UNKNOWN asks the provider, finds the charge went through, and replays it without charging again
    @Test
    void unknownIsResolvedByLookupOnRetry() throws InterruptedException {
        provider.answers(unknown());
        assertEquals(ChargeOutcome.UNKNOWN, service.charge(MERCHANT, KEY, AMOUNT).outcome());

        provider.lookupAnswer = Optional.of(approved("ref-1").call());
        Charge retry = service.charge(MERCHANT, KEY, AMOUNT);

        assertEquals(ChargeOutcome.APPROVED, retry.outcome());
        assertEquals("ref-1", retry.reference());
        assertTrue(retry.replayed());
        assertEquals(1, provider.charges);
    }

    // While the provider is still working on it, a retry stays UNKNOWN and must not charge again
    @Test
    void unknownStillRunningStaysUnknown() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);

        provider.lookupAnswer = Optional.of(unknown().call());

        assertEquals(ChargeOutcome.UNKNOWN, service.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(1, provider.charges);
    }

    // If the provider never received the request, nothing was charged, so the retry charges for real
    @Test
    void unknownThatNeverArrivedIsChargedOnRetry() throws InterruptedException {
        provider.answers(unknown(), approved("ref-2"));
        service.charge(MERCHANT, KEY, AMOUNT);

        provider.lookupAnswer = Optional.empty();
        Charge retry = service.charge(MERCHANT, KEY, AMOUNT);

        assertEquals("ref-2", retry.reference());
        assertFalse(retry.replayed());
        assertEquals(2, provider.charges);
    }

    // status() resolves an UNKNOWN through lookup too, then remembers the answer so it doesn't ask again
    @Test
    void statusResolvesUnknownAndRemembersTheAnswer() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);
        provider.lookupAnswer = Optional.of(approved("ref-1").call());

        assertEquals("ref-1", service.status(MERCHANT, KEY).orElseThrow().reference());
        provider.lookupAnswer = Optional.empty(); // the next status must come from memory, not the provider
        assertEquals("ref-1", service.status(MERCHANT, KEY).orElseThrow().reference());
    }

    // Over the global limit a new charge is THROTTLED, never sent, and its key freed so a later retry can charge
    @Test
    void overTheGlobalLimitIsThrottledAndNeverSent() throws InterruptedException {
        ChargeService limited = new ChargeService(() -> provider, settings(1, 1_000)); // global 1 per second, burst 1
        
        provider.answers(approved("ref-1"));
        limited.charge(MERCHANT, "first", AMOUNT);

        // The second charge is over the limit, so it's throttled and never sent
        Charge throttled = limited.charge(MERCHANT, KEY, AMOUNT);

        assertEquals(ChargeOutcome.THROTTLED, throttled.outcome());
        assertEquals(1, provider.charges);
        assertTrue(limited.status(MERCHANT, KEY).isEmpty(), "key should be free after being throttled");
        assertTrue(limited.retryAfter(MERCHANT).compareTo(Duration.ZERO) > 0);
    }

    // A merchant over its own limit is throttled, while another merchant can still charge
    @Test
    void merchantOverItsOwnLimitDoesNotBlockOthers() throws InterruptedException {
        ChargeService limited = new ChargeService(() -> provider, settings(1_000, 1)); // each merchant 1 per second
        provider.answers(approved("ref-1"), approved("ref-2"));
        limited.charge("noisy", "k1", AMOUNT);

        assertEquals(ChargeOutcome.THROTTLED, limited.charge("noisy", "k2", AMOUNT).outcome());
        assertEquals(ChargeOutcome.APPROVED, limited.charge("quiet", "k3", AMOUNT).outcome());
        assertTrue(limited.retryAfter("noisy").compareTo(Duration.ZERO) > 0);
        assertEquals(Duration.ZERO, limited.retryAfter("never-charged"));
    }

    // The merchant limit is checked first, so a noisy merchant's refused requests don't use up the shared global budget
    @Test
    void refusedMerchantRequestsDoNotSpendTheGlobalBudget() throws InterruptedException {
        ChargeService limited = new ChargeService(() -> provider, settings(20, 10)); // global burst 2, merchant burst 1
        provider.answers(approved("ref-1"), approved("ref-2"));
        limited.charge("noisy", "k1", AMOUNT); // global: 1 token left

        for (int i = 0; i < 5; i++) {
            assertEquals(ChargeOutcome.THROTTLED, limited.charge("noisy", "spam-" + i, AMOUNT).outcome());
        }
        assertEquals(ChargeOutcome.APPROVED, limited.charge("quiet", "k2", AMOUNT).outcome(), "the last global token is still there");
    }

    // Replays come from memory, so they're answered even when the global limit is used up
    @Test
    void replaysAreNeverThrottled() throws InterruptedException {
        ChargeService limited = new ChargeService(() -> provider, settings(1, 1_000));
        
        provider.answers(approved("ref-1"));
        limited.charge(MERCHANT, KEY, AMOUNT); // spends the only token

        Charge replay = limited.charge(MERCHANT, KEY, AMOUNT);

        assertEquals(ChargeOutcome.APPROVED, replay.outcome());
        assertTrue(replay.replayed());
    }

    // Two merchants may both use "order-1": they're two separate charges, and neither sees the other's
    @Test
    void sameKeyFromTwoMerchantsIsTwoSeparateCharges() throws InterruptedException {
        provider.answers(approved("ref-A"), approved("ref-B"));

        Charge a = service.charge("merchant-a", KEY, AMOUNT);
        Charge b = service.charge("merchant-b", KEY, AMOUNT + 500); // a different amount is fine: it's not the same payment

        assertEquals("ref-A", a.reference());
        assertEquals("ref-B", b.reference());
        assertFalse(b.replayed(), "merchant-b must not be replayed merchant-a's charge");
        assertEquals("ref-B", service.status("merchant-b", KEY).orElseThrow().reference());
        assertTrue(service.status("merchant-c", KEY).isEmpty(), "another merchant can't see the charge at all");
        assertEquals(2, provider.charges);
    }

    // The provider dedupes by key too, so it must get a different key per merchant, unambiguous even with ':' in the ids
    @Test
    void providerGetsAKeyScopedToTheMerchant() throws InterruptedException {
        provider.answers(approved("ref-1"), approved("ref-2"));

        service.charge("a:b", "c", AMOUNT);
        service.charge("a", "b:c", AMOUNT); // naive "merchant:key" would make both "a:b:c"

        assertEquals(2, provider.sentKeys.stream().distinct().count());
    }

    // Resolving an UNKNOWN asks the provider about the very key the charge was sent with
    @Test
    void lookupUsesTheSameKeyAsTheCharge() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);
        provider.lookupAnswer = Optional.of(approved("ref-1").call());

        service.status(MERCHANT, KEY);

        assertEquals(provider.sentKeys.get(0), provider.lookedUpKey);
    }

    // The priority reaches the provider, where its queue uses it; with none given it's interactive
    @Test
    void priorityIsPassedToTheProvider() throws InterruptedException {
        provider.answers(approved("ref-1"), approved("ref-2"));

        service.charge(MERCHANT, "k1", AMOUNT, Priority.BATCH);
        assertEquals(Priority.BATCH, provider.lastPriority);
        service.charge(MERCHANT, "k2", AMOUNT);
        assertEquals(Priority.INTERACTIVE, provider.lastPriority);
    }

    // Two providers offered in turn, first `provider` then `second`, like a router with two choices
    private final FakeProvider second = new FakeProvider("fake-2");
    private final List<Provider> turns = List.of(provider, second);
    private final AtomicInteger turn = new AtomicInteger();
    private final Router twoProviders = () -> turns.get(turn.getAndIncrement() % 2);

    @AfterEach
    void closeSecond() {
        second.close();
    }

    // Refused for capacity (nothing charged), the charge spills over to the other provider and is approved there
    @Test
    void refusedChargeSpillsOverToAnotherProvider() throws InterruptedException {
        ChargeService spilling = new ChargeService(twoProviders, settings(1_000, 1_000));
        provider.answers(result(ChargeOutcome.REJECTED, null));
        second.answers(approved("ref-2"));

        Charge charge = spilling.charge(MERCHANT, KEY, AMOUNT);

        assertEquals(ChargeOutcome.APPROVED, charge.outcome());
        assertEquals("fake-2", charge.provider());
        assertEquals(1, provider.charges);
        assertEquals(1, second.charges);
        assertEquals("ref-2", spilling.charge(MERCHANT, KEY, AMOUNT).reference(), "a retry replays the spilled charge");
    }

    // After spilling, the record points at the provider that has the request, so resolving an UNKNOWN asks that one
    @Test
    void spilledUnknownIsLookedUpAtTheProviderThatGotIt() throws InterruptedException {
        ChargeService spilling = new ChargeService(twoProviders, settings(1_000, 1_000));
        provider.answers(result(ChargeOutcome.REJECTED, null));
        second.answers(unknown());
        spilling.charge(MERCHANT, KEY, AMOUNT);
        second.lookupAnswer = Optional.of(approved("ref-2").call());

        assertEquals("ref-2", spilling.status(MERCHANT, KEY).orElseThrow().reference());
        assertEquals(null, provider.lookedUpKey, "the first provider never had it, so it isn't asked");
    }

    // The next provider gets only what's left of the caller's timeout, not a fresh one
    @Test
    void spilloverGetsOnlyTheTimeLeft() throws InterruptedException {
        ChargeService spilling = new ChargeService(twoProviders, settings(1_000, 1_000));
        provider.answers(() -> { Thread.sleep(50); return result(ChargeOutcome.REJECTED, null).call(); }); // refused after 50 ms
        second.answers(approved("ref-2"));

        spilling.charge(MERCHANT, KEY, AMOUNT);

        assertTrue(second.lastTimeout.toMillis() <= 200, "250 ms minus the 50 spent at the first, was " + second.lastTimeout.toMillis());
    }

    // A status check while the charge is still in progress (e.g. waiting in our queue, so the provider hasn't seen it yet)
    // must not free the key: otherwise a retry would charge again while the first is still on its way
    @Test
    void statusWhileInProgressNeverFreesTheKey() throws Exception {
        CountDownLatch atProvider = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        provider.answers(() -> { atProvider.countDown(); release.await(); return approved("ref-1").call(); });
        provider.lookupAnswer = Optional.empty(); // the provider has no record yet, as when the request is still in our queue

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Charge> first = executor.submit(() -> service.charge(MERCHANT, KEY, AMOUNT));
            try {
                assertTrue(atProvider.await(5, TimeUnit.SECONDS));

                assertEquals(ChargeOutcome.UNKNOWN, service.status(MERCHANT, KEY).orElseThrow().outcome(), "still processing");
                IdempotencyConflict e = assertThrows(IdempotencyConflict.class, () -> service.charge(MERCHANT, KEY, AMOUNT));
                assertEquals(IdempotencyConflict.Reason.IN_PROGRESS, e.reason(), "the key is still held");
            } finally {
                release.countDown(); // even if an assertion failed, so the test fails instead of hanging
            }
            assertEquals("ref-1", first.get(5, TimeUnit.SECONDS).reference());
        }
        assertEquals(1, provider.charges);
    }

    private static final Retry TWO_RETRIES = new Retry(2, Duration.ofMillis(10), Duration.ofMillis(50), 100);

    // A FAILED charge charged nothing, so it's tried again on another provider, with the same key; even a router that
    // prefers the one that failed (it offers it twice in every three) must not send the retry back there
    @Test
    void failedChargeIsRetriedOnAnotherProvider() throws InterruptedException {
        List<Provider> prefersFirst = List.of(provider, provider, second);
        AtomicInteger next = new AtomicInteger();
        ChargeService retrying = new ChargeService(() -> prefersFirst.get(next.getAndIncrement() % 3), settings(1_000, 1_000, true, TWO_RETRIES));
        provider.answers(result(ChargeOutcome.FAILED, null));
        second.answers(approved("ref-2"));

        Charge charge = retrying.charge(MERCHANT, KEY, AMOUNT);

        assertEquals(ChargeOutcome.APPROVED, charge.outcome());
        assertEquals("fake-2", charge.provider());
        assertEquals(provider.sentKeys, second.sentKeys, "the same idempotency key at both");
        assertEquals(1, provider.charges, "the retry didn't go back to the provider that failed");
    }

    // The retry waits a backoff first: at least half of the 10 ms base before the first retry
    @Test
    void retryWaitsABackoffFirst() throws InterruptedException {
        ChargeService retrying = new ChargeService(twoProviders, settings(1_000, 1_000, true, TWO_RETRIES));
        provider.answers(result(ChargeOutcome.FAILED, null));
        second.answers(approved("ref-2"));

        long start = System.nanoTime();
        retrying.charge(MERCHANT, KEY, AMOUNT);
        assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(5), "waited 5-10 ms before retrying");
    }

    // Paused by the controller (systemic trouble), a FAILED charge isn't retried even with retries configured
    @Test
    void pausedRetriesDontRetry() throws InterruptedException {
        ChargeService retrying = new ChargeService(twoProviders, settings(1_000, 1_000, true, TWO_RETRIES));
        
        provider.answers(result(ChargeOutcome.FAILED, null));
        retrying.pauseRetries(true);

        assertEquals(ChargeOutcome.FAILED, retrying.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(0, second.charges);
    }

    // With retries off (the default here), FAILED is the answer
    @Test
    void noRetryWhenSwitchedOff() throws InterruptedException {
        ChargeService plain = new ChargeService(twoProviders, settings(1_000, 1_000));
        provider.answers(result(ChargeOutcome.FAILED, null));

        assertEquals(ChargeOutcome.FAILED, plain.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(0, second.charges);
    }

    // An UNKNOWN is never retried, retries on or off: it may already be charged
    @Test
    void unknownIsNeverRetried() throws InterruptedException {
        ChargeService retrying = new ChargeService(twoProviders, settings(1_000, 1_000, true, TWO_RETRIES));
        provider.answers(unknown());

        assertEquals(ChargeOutcome.UNKNOWN, retrying.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(0, second.charges);
    }

    // When every provider has failed, the answer is FAILED and each was tried once
    @Test
    void givesUpWhenEveryProviderFails() throws InterruptedException {
        ChargeService retrying = new ChargeService(twoProviders, settings(1_000, 1_000, true, TWO_RETRIES));
        provider.answers(result(ChargeOutcome.FAILED, null));
        second.answers(result(ChargeOutcome.FAILED, null));

        assertEquals(ChargeOutcome.FAILED, retrying.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(1, provider.charges);
        assertEquals(1, second.charges);
        assertTrue(retrying.status(MERCHANT, KEY).isEmpty(), "nothing charged, so the key is free");
    }

    // With everything failing, the budget keeps retries near 10% of charges: 40 charges retry about 10 + 4 times, not 40
    @Test
    void budgetCapsRetriesWhenEverythingFails() throws InterruptedException {
        Retry budgeted = new Retry(2, Duration.ofMillis(1), Duration.ofMillis(1), 0.1);
        ChargeService retrying = new ChargeService(twoProviders, settings(1_000, 1_000, true, budgeted));
        for (int i = 0; i < 40; i++) {
            provider.answers(result(ChargeOutcome.FAILED, null));
            second.answers(result(ChargeOutcome.FAILED, null));
        }

        for (int i = 0; i < 40; i++) {
            turn.set(0); // always start at the first provider, so every retry goes to the second
            assertEquals(ChargeOutcome.FAILED, retrying.charge(MERCHANT, "k" + i, AMOUNT).outcome());
        }
        assertEquals(40, provider.charges);
        assertTrue(second.charges >= 12 && second.charges <= 14, "10 saved + 40 x 0.1 earned, was " + second.charges);
    }

    // No retry if the wait wouldn't fit in what's left: it fails at 180 ms (70 left), but the wait is 100-200 ms
    @Test
    void noRetryWithoutTimeForIt() throws InterruptedException {
        Retry slowBackoff = new Retry(2, Duration.ofMillis(200), Duration.ofMillis(400), 100);
        ChargeService retrying = new ChargeService(twoProviders, settings(1_000, 1_000, true, slowBackoff));
        provider.answers(() -> { Thread.sleep(180); return result(ChargeOutcome.FAILED, null).call(); });

        assertEquals(ChargeOutcome.FAILED, retrying.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(0, second.charges);
    }

    // FAILED and UNKNOWN never spill: a failure is a retry decision (week 4), and an UNKNOWN may already be charged
    @Test
    void failedAndUnknownNeverSpill() throws InterruptedException {
        ChargeService spilling = new ChargeService(twoProviders, settings(1_000, 1_000));
        provider.answers(result(ChargeOutcome.FAILED, null), unknown());

        assertEquals(ChargeOutcome.FAILED, spilling.charge(MERCHANT, "k1", AMOUNT).outcome());
        turn.set(0);
        assertEquals(ChargeOutcome.UNKNOWN, spilling.charge(MERCHANT, "k2", AMOUNT).outcome());
        assertEquals(0, second.charges);
    }

    // If every provider refuses, each is tried once, the answer is REJECTED, and the key is freed
    @Test
    void givesUpWhenEveryProviderRefuses() throws InterruptedException {
        ChargeService spilling = new ChargeService(twoProviders, settings(1_000, 1_000));
        provider.answers(result(ChargeOutcome.REJECTED, null));
        second.answers(result(ChargeOutcome.REJECTED, null));

        assertEquals(ChargeOutcome.REJECTED, spilling.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(1, provider.charges);
        assertEquals(1, second.charges);
        assertTrue(spilling.status(MERCHANT, KEY).isEmpty(), "nothing charged, so the key is free");
    }

    // With spillover switched off, a refusal is the answer
    @Test
    void noSpilloverWhenSwitchedOff() throws InterruptedException {
        ChargeService plain = new ChargeService(twoProviders, settings(1_000, 1_000, false));
        provider.answers(result(ChargeOutcome.REJECTED, null));

        assertEquals(ChargeOutcome.REJECTED, plain.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(0, second.charges);
    }

    private static long inMillis(long millis) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    // The reconciler settles an UNKNOWN by itself: the provider's answer is stored, so the client's next question is answered from memory
    @Test
    void reconcilerSettlesAnUnknownWithoutTheClient() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);
        provider.lookupAnswer = Optional.of(approved("ref-1").call());

        assertEquals(1, service.reconcile(inMillis(150)));
        assertEquals(0, service.openUnknowns());
        provider.lookupAnswer = Optional.empty(); // from now on, answers must come from memory
        assertEquals("ref-1", service.status(MERCHANT, KEY).orElseThrow().reference());
    }

    // Not before the first check is due (100 ms)
    @Test
    void reconcilerWaitsForTheFirstCheck() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);

        assertEquals(0, service.reconcile(inMillis(10)));
        assertEquals(0, provider.lookups);
        assertEquals(1, service.openUnknowns());
    }

    // While the provider still doesn't know, lookups back off: 100 ms, then 200 ms more, then 400 ms more
    @Test
    void reconcilerBacksOff() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);
        provider.lookupAnswer = Optional.of(unknown().call());

        service.reconcile(inMillis(110));
        assertEquals(1, provider.lookups);
        service.reconcile(inMillis(250)); // the next is due 200 ms after the first lookup
        assertEquals(1, provider.lookups, "too soon");
        service.reconcile(inMillis(320));
        assertEquals(2, provider.lookups);
    }

    // If the provider says it never arrived, nothing was charged, so the key is freed for a real retry
    @Test
    void reconcilerFreesTheKeyWhenNothingWasCharged() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);
        provider.lookupAnswer = Optional.empty();

        assertEquals(1, service.reconcile(inMillis(150)));
        assertTrue(service.status(MERCHANT, KEY).isEmpty());
    }

    // Unknown for too long: parked as a dead letter, and the key stays held so a retry can never charge it twice
    @Test
    void reconcilerGivesUpButHoldsTheKey() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);
        provider.lookupAnswer = Optional.of(unknown().call());

        service.reconcile(inMillis(61_000));
        assertEquals(1, service.deadLetterCount());
        assertEquals(0, service.openUnknowns());
        assertEquals(ChargeOutcome.UNKNOWN, service.charge(MERCHANT, KEY, AMOUNT).outcome(), "still held, never charged again");
        assertEquals(1, provider.charges);
    }

    // Settled by the client first (its own GET): the reconciler just drops it, without asking the provider again
    @Test
    void reconcilerSkipsWhatTheClientAlreadySettled() throws InterruptedException {
        provider.answers(unknown());
        service.charge(MERCHANT, KEY, AMOUNT);
        provider.lookupAnswer = Optional.of(approved("ref-1").call());
        service.status(MERCHANT, KEY); // the client asks first
        int lookupsSoFar = provider.lookups;

        assertEquals(0, service.reconcile(inMillis(150)));
        assertEquals(lookupsSoFar, provider.lookups);
        assertEquals(0, service.openUnknowns());
    }

    // A crash mid-charge leaves an UNKNOWN too, and that's reconciled like any other
    @Test
    void reconcilerAlsoTakesCrashedCharges() {
        provider.answers(() -> { throw new IllegalStateException("provider crashed"); });
        assertThrows(IllegalStateException.class, () -> service.charge(MERCHANT, KEY, AMOUNT));

        assertEquals(1, service.openUnknowns());
    }

    // A key that was never used has no status
    @Test
    void statusOfUnusedKeyIsEmpty() {
        assertTrue(service.status(MERCHANT, "never-used").isEmpty());
    }

    // If the provider call blows up, the request may still have arrived, so the key is held as UNKNOWN, not freed
    @Test
    void providerCrashHoldsTheKeyAsUnknown() throws InterruptedException {
        provider.answers(() -> { throw new IllegalStateException("provider crashed"); });
        assertThrows(IllegalStateException.class, () -> service.charge(MERCHANT, KEY, AMOUNT));

        provider.lookupAnswer = Optional.of(unknown().call());

        assertEquals(ChargeOutcome.UNKNOWN, service.status(MERCHANT, KEY).orElseThrow().outcome());
        assertEquals(ChargeOutcome.UNKNOWN, service.charge(MERCHANT, KEY, AMOUNT).outcome());
        assertEquals(1, provider.charges);
    }

    // One scripted provider answer; may block or throw, like a real call
    @FunctionalInterface
    private interface Answer {
        ChargeResult call() throws InterruptedException;
    }

    // A provider whose answers each test scripts in advance, and which counts how often it was charged
    private static final class FakeProvider extends SimulatedProvider {

        private final Queue<Answer> answers = new ArrayDeque<>();
        private Optional<ChargeResult> lookupAnswer = Optional.empty();
        private volatile int charges = 0;
        private final List<String> sentKeys = new CopyOnWriteArrayList<>(); // keys the provider saw
        private volatile String lookedUpKey;
        private volatile Priority lastPriority; // what the service passed on
        private volatile int lookups = 0;
        private volatile Duration lastTimeout;  // the time it was given

        FakeProvider() {
            this("fake");
        }

        FakeProvider(String id) {
            super(id, Duration.ZERO, 0, 0, new CapacityGate(1, 0, Duration.ZERO));
        }

        void answers(Answer... next) {
            answers.addAll(List.of(next));
        }

        @Override
        public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) throws InterruptedException {
            lastTimeout = timeout;
            Answer next;
            synchronized (this) {
                charges++;
                sentKeys.add(idempotencyKey);
                next = answers.remove(); // throws if a test charges more often than it scripted
            }
            return next.call();
        }

        @Override
        public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout, Priority priority) throws InterruptedException {
            lastPriority = priority;
            return charge(idempotencyKey, amountCents, timeout);
        }

        @Override
        public Optional<ChargeResult> lookup(String idempotencyKey) {
            lookedUpKey = idempotencyKey;
            lookups++;
            return lookupAnswer;
        }
    }

    private static Answer approved(String reference) {
        return result(ChargeOutcome.APPROVED, reference);
    }

    private static Answer unknown() {
        return result(ChargeOutcome.UNKNOWN, null);
    }

    private static Answer result(ChargeOutcome outcome, String reference) {
        return () -> new ChargeResult(outcome, reference, Duration.ofMillis(10));
    }

    // Only the timeout, the limits and spillover matter to ChargeService; the provider list just has to be valid
    private static Settings settings(int globalLimitPerSecond, int merchantLimitPerSecond) {
        return settings(globalLimitPerSecond, merchantLimitPerSecond, true);
    }

    private static Settings settings(int globalLimitPerSecond, int merchantLimitPerSecond, boolean spillover) {
        return settings(globalLimitPerSecond, merchantLimitPerSecond, spillover, Retry.NONE);
    }

    private static Settings settings(int globalLimitPerSecond, int merchantLimitPerSecond, boolean spillover, Retry retry) {
        return new Settings(Duration.ofMillis(250), Duration.ofMillis(200), 0, globalLimitPerSecond, merchantLimitPerSecond, Router.Strategy.ROUND_ROBIN, spillover, retry, Reconcile.DEFAULT, FlowControlConfig.ControllerSettings.OFF,
                List.of(new ProviderSpec("fake", 1, Duration.ofMillis(1), 0, 0)), null, 1);
    }
}
