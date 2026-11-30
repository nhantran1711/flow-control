package io.flowcontrol.limit;

import java.util.Locale;

/** How urgent a charge is: a customer waiting at checkout, or a background job such as a subscription renewal. */
public enum Priority {

    INTERACTIVE,
    BATCH;

    // Parses a header value such as "interactive" or "BATCH"; anything else is the caller's mistake
    public static Priority parse(String value) {
        try {
            return valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("priority must be interactive or batch, was " + value, e);
        }
    }
}
