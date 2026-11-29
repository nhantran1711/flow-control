package io.flowcontrol.routing;

import io.flowcontrol.provider.SimulatedProvider;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Decides which provider handles the next charge.
 *
 * Callers only depend on this interface, so routing strategies can be swapped without changing them.
 * Implementations must be safe to call from many threads at once.
 */
@FunctionalInterface
public interface Router {

    /** Picks the provider for the next charge. */
    SimulatedProvider pick();

    /**
     * Takes turns: A, B, C, A, B, C... Every provider gets an equal share,
     * however big or busy it is.
     */
    static Router roundRobin(List<SimulatedProvider> providers) {

        // If providers is empty
        if (providers.isEmpty()) {
            throw new IllegalArgumentException("need at least one provider");
        }

        // Immutable copy of the list, so it's safe to share between threads
        List<SimulatedProvider> turns = List.copyOf(providers); // immutable, so it's safe to share between threads
        AtomicLong next = new AtomicLong();                     // atomic, so two threads never get the same turn

        return () -> turns.get((int) (next.getAndIncrement() % turns.size()));
    }
}
