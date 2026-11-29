package io.flowcontrol.provider;

/** What a payment provider says happened to a charge. */
public enum ChargeOutcome {

    /** The money was taken from the customer. */
    APPROVED,

    /** The bank refused, e.g. insufficient funds. Final: retrying will not help. */
    DECLINED,

    /** The provider hit an error and charged nothing. Safe to retry later. */
    FAILED,

    /** The provider was too busy to take the request, so nothing was charged. Retry later, slower. */
    REJECTED,

    /** The provider never answered, so the card may still have been charged. Not safe to retry blindly: look it up first. */
    UNKNOWN;

    /** True if the customer was definitely not charged. */
    public boolean nothingCharged() {
        return this == FAILED || this == REJECTED;
    }
}
