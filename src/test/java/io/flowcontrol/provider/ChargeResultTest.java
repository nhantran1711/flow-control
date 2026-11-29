package io.flowcontrol.provider;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class ChargeResultTest {

    private static final Duration LATENCY = Duration.ofMillis(80);

    // FAILED, REJECTED, THROTTLED and UNKNOWN never charged or never heard back, so a reference would be a lie
    @ParameterizedTest
    @EnumSource(value = ChargeOutcome.class, names = {"FAILED", "REJECTED", "THROTTLED", "UNKNOWN"})
    void outcomeWithoutAChargeCannotHaveAReference(ChargeOutcome outcome) {
        assertThrows(IllegalArgumentException.class, () -> new ChargeResult(outcome, "provider-a_123", LATENCY));
    }

    // The same outcomes are fine without a reference
    @ParameterizedTest
    @EnumSource(value = ChargeOutcome.class, names = {"FAILED", "REJECTED", "THROTTLED", "UNKNOWN"})
    void outcomeWithoutAChargeIsValidWithNoReference(ChargeOutcome outcome) {
        assertDoesNotThrow(() -> new ChargeResult(outcome, null, LATENCY));
    }

    // APPROVED and DECLINED were recorded by the provider, so they carry its reference
    @ParameterizedTest
    @EnumSource(value = ChargeOutcome.class, names = {"APPROVED", "DECLINED"})
    void recordedOutcomeAcceptsAReference(ChargeOutcome outcome) {
        assertDoesNotThrow(() -> new ChargeResult(outcome, "provider-a_123", LATENCY));
    }

    // Outcome and latency are required, so a half-built result can never exist
    @Test
    void outcomeAndLatencyAreRequired() {
        assertThrows(NullPointerException.class, () -> new ChargeResult(null, null, LATENCY));
        assertThrows(NullPointerException.class, () -> new ChargeResult(ChargeOutcome.APPROVED, "ref", null));
    }
}
