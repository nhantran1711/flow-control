package io.flowcontrol.limit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.flowcontrol.limit.CircuitBreaker.Permit;
import io.flowcontrol.limit.CircuitBreaker.State;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.Test;

class CircuitBreakerTest {

    private final AtomicLong now = new AtomicLong(); // fake clock

    // Last 10 calls, at least 5 of them, opens at 50% failed, 1 s cool-down, 2 trial calls
    private final CircuitBreaker breaker = new CircuitBreaker(10, 5, 0.5, Duration.ofSeconds(1), 2, now::get);

    // Below the threshold it stays closed: 4 failures in 10 is 40%
    @Test
    void staysClosedBelowTheThreshold() {
        calls(6, false);
        calls(4, true);

        assertEquals(State.CLOSED, breaker.state());
        assertTrue(breaker.tryAcquire().isPresent());
    }

    // At the threshold it opens and refuses calls: 5 failures in 10 is 50%
    @Test
    void opensAtTheThreshold() {
        calls(5, false);
        calls(5, true);

        assertEquals(State.OPEN, breaker.state());
        assertTrue(breaker.tryAcquire().isEmpty());
        assertTrue(breaker.refusing());
    }

    // Too few calls to judge: 3 failures out of 3 is 100%, but the minimum is 5
    @Test
    void needsAMinimumNumberOfCalls() {
        calls(3, true);
        assertEquals(State.CLOSED, breaker.state());

        calls(2, true);
        assertEquals(State.OPEN, breaker.state(), "the 5th call makes it judgeable");
    }

    // Only the most recent calls count: old failures roll out of the window
    @Test
    void oldFailuresRollOutOfTheWindow() {
        calls(5, false);
        calls(4, true);   // 4 of 9: below 50%
        calls(10, false); // the 4 failures roll out of the window

        calls(4, true);   // 4 of the last 10; with the old ones still counted it would be 8 and open
        assertEquals(State.CLOSED, breaker.state());
    }

    // While open nothing goes through until the cool-down ends; then it's half-open and lets trials through
    @Test
    void coolDownThenHalfOpen() {
        calls(5, true);

        advance(999);
        assertTrue(breaker.tryAcquire().isEmpty());
        advance(1);
        assertTrue(breaker.tryAcquire().isPresent());
        assertEquals(State.HALF_OPEN, breaker.state());
    }

    // Half-open lets only the trial calls through
    @Test
    void halfOpenAllowsOnlyTheTrialCalls() {
        calls(5, true);
        advance(1_000);

        assertTrue(breaker.tryAcquire().isPresent());
        assertTrue(breaker.tryAcquire().isPresent());
        assertTrue(breaker.tryAcquire().isEmpty(), "only 2 trials");
        assertTrue(breaker.refusing());
    }

    // Every trial succeeds: closed again, with a clean window, so a single failure doesn't reopen it
    @Test
    void passingTrialsClose() {
        calls(5, true);
        advance(1_000);
        breaker.tryAcquire().orElseThrow().success();
        breaker.tryAcquire().orElseThrow().success();

        assertEquals(State.CLOSED, breaker.state());
        calls(4, true);
        assertEquals(State.CLOSED, breaker.state(), "the old failures were forgotten; 4 calls is below the minimum");
    }

    // One failed trial: open again, and the cool-down starts over
    @Test
    void aFailedTrialReopens() {
        calls(5, true);
        advance(1_000);
        breaker.tryAcquire().orElseThrow().failure();

        assertEquals(State.OPEN, breaker.state());
        advance(999);
        assertTrue(breaker.tryAcquire().isEmpty(), "a fresh cool-down from the failed trial");
    }

    // A call let through before the breaker opened says nothing about now, so its late success isn't a trial
    @Test
    void lateOutcomesFromBeforeAreIgnored() {
        Permit early = breaker.tryAcquire().orElseThrow(); // let through while closed
        calls(5, true);                                    // then it opens
        advance(1_000);
        Permit trial = breaker.tryAcquire().orElseThrow(); // half-open now

        early.success(); // arrives late: must not count as a passed trial
        trial.success();
        assertEquals(State.HALF_OPEN, breaker.state(), "one of two trials passed, so still testing");
    }

    // A cancelled call doesn't count either way, and in half-open its trial slot goes back for someone else
    @Test
    void cancelCountsForNothingAndGivesTheTrialBack() {
        calls(5, true);
        advance(1_000);
        breaker.tryAcquire().orElseThrow().cancel();
        breaker.tryAcquire().orElseThrow().cancel();

        Permit first = breaker.tryAcquire().orElseThrow();  // still 2 trials available after the cancels
        Permit second = breaker.tryAcquire().orElseThrow();
        first.success();
        second.success();
        assertEquals(State.CLOSED, breaker.state());
    }

    // Two breakers in a group: same settings as `breaker`, sharing the fake clock
    private CircuitBreaker member(CircuitBreaker.Group group) {
        return new CircuitBreaker(10, 5, 0.5, Duration.ofSeconds(1), 2, now::get, group);
    }

    private static void fail(CircuitBreaker b, int count) {
        for (int i = 0; i < count; i++) {
            b.tryAcquire().ifPresent(Permit::failure);
        }
    }

    // When the others are failing too, the problem is everywhere: nobody opens, since that would only remove capacity
    @Test
    void groupOpensNobodyWhenEveryoneIsFailing() {
        CircuitBreaker.Group group = new CircuitBreaker.Group();
        CircuitBreaker first = member(group), second = member(group);

        // Both settle around 40% failed: below the 50% threshold, but not healthy (above 25%)
        for (CircuitBreaker b : List.of(first, second)) {
            for (int i = 0; i < 6; i++) b.tryAcquire().orElseThrow().success();
            fail(b, 4);
        }
        fail(first, 5); // first crosses 50%, but second isn't healthy enough to take over

        assertEquals(State.CLOSED, first.state());
        assertEquals(State.CLOSED, second.state());
    }

    // When only one is failing and another is healthy, the failing one opens as usual
    @Test
    void groupOpensTheOneThatIsWorse() {
        CircuitBreaker.Group group = new CircuitBreaker.Group();
        CircuitBreaker failing = member(group), healthy = member(group);
        for (int i = 0; i < 10; i++) healthy.tryAcquire().orElseThrow().success();

        fail(failing, 5);
        assertEquals(State.OPEN, failing.state());
    }

    // The last member still in service never opens: a degraded provider beats refusing everything
    @Test
    void groupNeverOpensTheLastOneStanding() {
        CircuitBreaker.Group group = new CircuitBreaker.Group();
        CircuitBreaker first = member(group), second = member(group);

        fail(first, 5);
        assertEquals(State.OPEN, first.state());
        fail(second, 20);
        assertEquals(State.CLOSED, second.state(), "first is out, so second keeps serving");
        assertFalse(second.refusing());
    }

    // Once the first is back in service, the second may open
    @Test
    void anotherMayOpenOnceOneIsBack() {
        CircuitBreaker.Group group = new CircuitBreaker.Group();
        CircuitBreaker first = member(group), second = member(group);
        fail(first, 5);
        advance(1_000);
        first.tryAcquire().orElseThrow().success();
        first.tryAcquire().orElseThrow().success();
        assertEquals(State.CLOSED, first.state());

        fail(second, 5);
        assertEquals(State.OPEN, second.state());
    }

    // A member that's out and fails its trial stays out; the group doesn't let the other open meanwhile
    @Test
    void aFailedTrialKeepsItOutAndTheOtherIn() {
        CircuitBreaker.Group group = new CircuitBreaker.Group();
        CircuitBreaker first = member(group), second = member(group);
        fail(first, 5);
        advance(1_000);
        first.tryAcquire().orElseThrow().failure(); // half-open trial fails: back to open

        fail(second, 20);
        assertEquals(State.OPEN, first.state());
        assertEquals(State.CLOSED, second.state());
    }

    // Two members failing at the same moment can't both open: the group's check and count happen together
    @Test
    void neverAllOpenEvenWhenTheyTripTogether() throws Exception {
        for (int round = 0; round < 200; round++) {
            CircuitBreaker.Group group = new CircuitBreaker.Group();
            CircuitBreaker first = member(group), second = member(group);
            CountDownLatch go = new CountDownLatch(1);

            try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
                executor.submit(() -> { go.await(); fail(first, 20); return null; });
                executor.submit(() -> { go.await(); fail(second, 20); return null; });
                go.countDown();
            }
            assertFalse(first.state() == State.OPEN && second.state() == State.OPEN, "both opened in round " + round);
        }
    }

    // Held (systemic trouble): an open member lets calls through and isn't refusing; outcomes meanwhile are ignored
    @Test
    void holdingKeepsEveryoneInService() {
        CircuitBreaker.Group group = new CircuitBreaker.Group();
        CircuitBreaker first = member(group), second = member(group);
        fail(first, 5);
        assertEquals(State.OPEN, first.state());

        group.hold(true);
        assertFalse(first.refusing());
        first.tryAcquire().orElseThrow().failure();
        fail(second, 20);
        assertEquals(State.CLOSED, second.state(), "nobody may open while held");

        group.hold(false);
        assertTrue(first.refusing(), "released: the open breaker is open again");
    }

    // Calls let through just before the hold but reported during it can't open a breaker either, even with a healthy member around
    @Test
    void holdingBlocksOpeningFromEarlierCalls() {
        CircuitBreaker.Group group = new CircuitBreaker.Group();
        CircuitBreaker failing = member(group), other = member(group), healthy = member(group);
        
        // 10 healthy calls to make the group healthy, then 5 failing calls to open the failing member
        for (int i = 0; i < 10; i++)  {
            healthy.tryAcquire().orElseThrow().success();
        }

        List<Permit> early = new ArrayList<>();
        
        // 5 failing calls to the failing member, but not reported yet
        for (int i = 0; i < 5; i++)  {
            early.add(failing.tryAcquire().orElseThrow()); // let through before the hold
        }

        // The group is held, so the failing member can't open even when the early calls are reported
        group.hold(true);
        early.forEach(Permit::failure);

        assertEquals(State.CLOSED, failing.state());
        assertFalse(other.refusing());
    }

    // Each permit is reported once; a second report is a bug in the caller
    @Test
    void permitIsReportedOnce() {
        Permit permit = breaker.tryAcquire().orElseThrow();
        permit.success();

        assertThrows(IllegalStateException.class, permit::failure);
    }

    // Many threads at once can't get more than the trial calls while half-open
    @Test
    void onlyTheTrialCallsUnderConcurrency() {
        CircuitBreaker wide = new CircuitBreaker(10, 5, 0.5, Duration.ofSeconds(1), 3, now::get);
        for (int i = 0; i < 5; i++) wide.tryAcquire().orElseThrow().failure();
        advance(1_000);
        LongAdder granted = new LongAdder();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 1_000; i++) {
                executor.submit(() -> { if (wide.tryAcquire().isPresent()) granted.increment(); });
            }
        }
        assertEquals(3, granted.sum());
    }

    // Settings that make no sense are refused
    @Test
    void rejectsImpossibleSettings() {
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreaker(0, 1, 0.5, Duration.ofSeconds(1), 1, now::get));
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreaker(10, 11, 0.5, Duration.ofSeconds(1), 1, now::get));
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreaker(10, 5, 0, Duration.ofSeconds(1), 1, now::get));
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreaker(10, 5, 0.5, Duration.ZERO, 1, now::get));
        assertThrows(IllegalArgumentException.class, () -> new CircuitBreaker(10, 5, 0.5, Duration.ofSeconds(1), 0, now::get));
        assertFalse(breaker.refusing(), "a new breaker is closed");
    }

    // `count` calls through the breaker, each reported as failed or not
    private void calls(int count, boolean failed) {
        for (int i = 0; i < count; i++) {
            Permit permit = breaker.tryAcquire().orElseThrow();
            if (failed) permit.failure(); else permit.success();
        }
    }

    private void advance(long millis) {
        now.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
    }
}
