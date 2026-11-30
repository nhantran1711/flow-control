package io.flowcontrol.limit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.Test;

class RetryBudgetTest {

    // A new budget starts full, so the first failures can be retried; then it's empty
    @Test
    void startsFull() {
        RetryBudget budget = new RetryBudget(0.1, 3);

        assertTrue(budget.tryRetry());
        assertTrue(budget.tryRetry());
        assertTrue(budget.tryRetry());
        assertFalse(budget.tryRetry());
    }

    // Each charge earns a tenth of a retry, so 10 charges pay for one more
    @Test
    void chargesEarnRetries() {
        RetryBudget budget = new RetryBudget(0.1, 3);
        for (int i = 0; i < 3; i++) {
            assertTrue(budget.tryRetry()); // empty it (bounded, so a free retry fails instead of hanging)
        }
        assertFalse(budget.tryRetry());

        for (int i = 0; i < 9; i++) {
            budget.deposit();
        }
        assertFalse(budget.tryRetry(), "9 charges earn 0.9 of a retry");
        budget.deposit();
        assertTrue(budget.tryRetry(), "the 10th makes a whole one");
    }

    // Quiet periods don't bank unlimited retries: savings stop at the maximum
    @Test
    void savingsAreCapped() {
        RetryBudget budget = new RetryBudget(0.1, 3);
        for (int i = 0; i < 1_000; i++) { 
            budget.deposit();
        }

        int allowed = 0;
        for (int i = 0; i < 100; i++) {
            if (budget.tryRetry()) allowed++;
        }
        assertEquals(3, allowed);
    }

    // Under constant failure, retries settle at the ratio of traffic: 1,000 charges allow about 100 retries
    @Test
    void retriesStayAtTheRatioOfTraffic() {
        RetryBudget budget = new RetryBudget(0.1, 10);
        int retries = 0;
        for (int i = 0; i < 1_000; i++) {
            budget.deposit();
            if (budget.tryRetry()) retries++; // every charge fails and wants a retry
        }
        assertTrue(retries >= 100 && retries <= 110, "about 10% (+ the starting 10), was " + retries);
    }

    // Many threads at once can't spend more than was saved
    @Test
    void neverOverspendsUnderConcurrency() {
        RetryBudget budget = new RetryBudget(0.1, 50);
        LongAdder allowed = new LongAdder();

        // 1,000 charges arrive at once, each failing and wanting a retry; only 50 can be allowed
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 1_000; i++) {
                executor.submit(() -> { if (budget.tryRetry()) allowed.increment(); });
            }
        }
        assertEquals(50, allowed.sum());
    }

    // A ratio of zero or less would never allow a retry, and nothing saved makes no sense either
    @Test
    void rejectsImpossibleSettings() {
        assertThrows(IllegalArgumentException.class, () -> new RetryBudget(0, 10));
        assertThrows(IllegalArgumentException.class, () -> new RetryBudget(Double.NaN, 10));
        assertThrows(IllegalArgumentException.class, () -> new RetryBudget(0.1, 0));
    }
}
