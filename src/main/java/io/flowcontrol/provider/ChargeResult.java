package io.flowcontrol.provider;

import java.time.Duration;
import java.util.Objects;

/**
 * The provider's answer to one charge.
 *
 * @param outcome   what happened
 * @param reference the provider's ID for the charge, or null if nothing was charged or the caller
 *                  never got an answer
 * @param latency   how long the caller waited
 */
public record ChargeResult(ChargeOutcome outcome, String reference, Duration latency) {

    // Compact constructor: runs before the fields are set, so bad results can never exist.
    public ChargeResult {
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(latency, "latency");

        // If the caller never got an answer, there is no reference. If the caller did get an answer, there must be a reference.
        if ((outcome.nothingCharged() || outcome == ChargeOutcome.UNKNOWN) && reference != null) {
            throw new IllegalArgumentException(outcome + " charge has no reference");
        }
    }
}
