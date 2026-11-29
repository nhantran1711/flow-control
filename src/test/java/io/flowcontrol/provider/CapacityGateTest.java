package io.flowcontrol.provider;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class CapacityGateTest {

    // Two workers let two requests in; with no waiting line, the third is turned away at once
    @Test
    void admitsUpToWorkersThenRejectsWhenThereIsNoLine() throws InterruptedException {
        CapacityGate gate = new CapacityGate(2, 0, Duration.ofSeconds(5));

        assertTrue(gate.enter());
        assertTrue(gate.enter());
        assertFalse(gate.enter()); // both workers busy and no room to wait, so turned away at once
    }

    // A worker given back with leave() can be taken by the next request
    @Test
    void freedWorkerCanBeTakenAgain() throws InterruptedException {
        CapacityGate gate = new CapacityGate(1, 0, Duration.ofSeconds(5));

        assertTrue(gate.enter());
        gate.leave();
        assertTrue(gate.enter());
    }

    // A request waiting in line is woken by leave() and gets the freed worker
    @Test
    void waiterGetsTheWorkerWhenItIsFreed() throws Exception {
        CapacityGate gate = new CapacityGate(1, 1, Duration.ofSeconds(5));
        assertTrue(gate.enter());

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            AtomicReference<Thread> waiter = new AtomicReference<>();
            Future<Boolean> admitted = executor.submit(() -> {
                waiter.set(Thread.currentThread());
                return gate.enter();
            });

            awaitParkedInLine(waiter);
            gate.leave();

            // Admitted long before its 5 s limit, so it was woken by leave(), not by the timeout
            assertTrue(admitted.get(1, TimeUnit.SECONDS));
        }
    }

    // With the only place in line taken, a newcomer is rejected straight away instead of waiting
    @Test
    void lineIsFullSoNewcomerIsRejectedWithoutWaiting() throws Exception {
        CapacityGate gate = new CapacityGate(1, 1, Duration.ofSeconds(5));
        assertTrue(gate.enter());

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            AtomicReference<Thread> waiter = new AtomicReference<>();
            Future<Boolean> first = executor.submit(() -> {
                waiter.set(Thread.currentThread());
                return gate.enter();
            });
            awaitParkedInLine(waiter);

            long start = System.nanoTime();
            assertFalse(gate.enter()); // the one place in line is taken
            assertTrue(Duration.ofNanos(System.nanoTime() - start).toMillis() < 1_000, "rejected without waiting");

            gate.leave();
            assertTrue(first.get(1, TimeUnit.SECONDS));
        }
    }

    // A waiter that never gets a worker gives up, but only after waiting the full maxWait
    @Test
    void waiterGivesUpAfterMaxWait() throws InterruptedException {

        Duration maxWait = Duration.ofMillis(50);
        CapacityGate gate = new CapacityGate(1, 1, maxWait);
        assertTrue(gate.enter());

        long start = System.nanoTime();
        assertFalse(gate.enter());
        assertTrue(System.nanoTime() - start >= maxWait.toNanos(), "waited the full maxWait first");
    }

    // Calling leave() without a matching enter() is a bug, so it throws
    @Test
    void leaveWithoutEnterIsABug() {
        CapacityGate gate = new CapacityGate(1, 0, Duration.ZERO);

        assertThrows(IllegalStateException.class, gate::leave);
    }

    // The constructor refuses zero workers, a negative line length and a negative wait
    @Test
    void rejectsImpossibleSizes() {
        assertThrows(IllegalArgumentException.class, () -> new CapacityGate(0, 0, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new CapacityGate(1, -1, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new CapacityGate(1, 0, Duration.ofMillis(-1)));
    }

    // Waits until the thread is parked in awaitNanos, i.e. standing in the line; avoids guessing with a sleep
    private static void awaitParkedInLine(AtomicReference<Thread> waiter) throws InterruptedException {
        
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        
        // Wait until the waiter thread is actually parked in awaitNanos, i.e. standing in the line; avoids guessing with a sleep
        while (waiter.get() == null || waiter.get().getState() != Thread.State.TIMED_WAITING) {
            assertTrue(System.nanoTime() < deadline, "waiter never joined the line");
            Thread.onSpinWait();
        }
    }
}
