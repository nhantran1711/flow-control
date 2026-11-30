package io.flowcontrol.api;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.flowcontrol.engine.ChargeService;
import io.flowcontrol.engine.ChargeService.Charge;
import io.flowcontrol.engine.ChargeService.IdempotencyConflict;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.provider.ChargeOutcome;
import java.time.Duration;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@WebMvcTest(ChargeController.class)
class ChargeControllerTest {

    private static final String MERCHANT = "merchant-1";
    private static final String KEY = "key-1";

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private ChargeService chargeService;

    // Each outcome gets the status that tells the client what to do next, and the outcome in the body
    @ParameterizedTest
    @CsvSource({"APPROVED, 201", "DECLINED, 402", "FAILED, 502", "REJECTED, 503", "THROTTLED, 429", "UNKNOWN, 202"})
    void eachOutcomeMapsToItsStatus(ChargeOutcome outcome, int expectedStatus) throws Exception {
        String reference = outcome == ChargeOutcome.APPROVED || outcome == ChargeOutcome.DECLINED ? "ref-1" : null;
        when(chargeService.charge(MERCHANT, KEY, 1_000, Priority.INTERACTIVE)).thenReturn(charge(outcome, reference, false));

        mvc.perform(postCharge(KEY, 1_000))
                .andExpect(status().is(expectedStatus))
                .andExpect(jsonPath("$.outcome").value(outcome.name()));
    }

    // The body carries the provider, reference and latency, and the header says whether it's a replay
    @Test
    void replayIsFlaggedInTheHeaderAndBodyHasTheDetails() throws Exception {
        when(chargeService.charge(MERCHANT, KEY, 1_000, Priority.INTERACTIVE)).thenReturn(charge(ChargeOutcome.APPROVED, "ref-1", true));

        mvc.perform(postCharge(KEY, 1_000))
                .andExpect(status().isCreated())
                .andExpect(header().string("Idempotent-Replayed", "true"))
                .andExpect(jsonPath("$.provider").value("provider-a"))
                .andExpect(jsonPath("$.reference").value("ref-1"))
                .andExpect(jsonPath("$.latencyMs").value(80));
    }

    // A throttled charge is 429 with Retry-After in whole seconds, rounded up so the client doesn't come back too early
    @Test
    void throttledChargeTellsTheClientWhenToComeBack() throws Exception {
        when(chargeService.charge(MERCHANT, KEY, 1_000, Priority.INTERACTIVE)).thenReturn(charge(ChargeOutcome.THROTTLED, null, false));
        when(chargeService.retryAfter(MERCHANT)).thenReturn(Duration.ofMillis(1_200));

        // The Retry-After header is in whole seconds, so round up: telling the client to come back too early just gets another 429
        mvc.perform(postCharge(KEY, 1_000))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string("Retry-After", "2"));
    }

    // Other outcomes carry no Retry-After
    @Test
    void onlyThrottledChargesHaveRetryAfter() throws Exception {
        when(chargeService.charge(MERCHANT, KEY, 1_000, Priority.INTERACTIVE)).thenReturn(charge(ChargeOutcome.APPROVED, "ref-1", false));

        // The Retry-After header is only for throttled charges, so the client doesn't wait unnecessarily
        mvc.perform(postCharge(KEY, 1_000)).andExpect(header().doesNotExist("Retry-After"));
    }

    // Payment-Priority is passed to the service; without it a charge counts as interactive
    @Test
    void priorityHeaderReachesTheService() throws Exception {
        when(chargeService.charge(MERCHANT, KEY, 1_000, Priority.BATCH)).thenReturn(charge(ChargeOutcome.APPROVED, "ref-1", false));

        mvc.perform(postCharge(KEY, 1_000).header("Payment-Priority", "batch")).andExpect(status().isCreated());
        verify(chargeService).charge(MERCHANT, KEY, 1_000, Priority.BATCH);
    }

    // An unknown priority is a client mistake, so it's a 400 and nothing is charged
    @Test
    void unknownPriorityIs400() throws Exception {
        mvc.perform(postCharge(KEY, 1_000).header("Payment-Priority", "urgent")).andExpect(status().isBadRequest());

        verifyNoInteractions(chargeService);
    }

    // Bad input is refused with 400 problem+json before the service is ever called
    @Test
    void badRequestsAreRefusedBeforeCharging() throws Exception {
        mvc.perform(postCharge(" ", 1_000)).andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
        mvc.perform(postCharge("k".repeat(256), 1_000)).andExpect(status().isBadRequest());
        mvc.perform(postCharge(KEY, 0)).andExpect(status().isBadRequest());
        mvc.perform(post("/charges").header("Merchant-Id", MERCHANT).contentType(MediaType.APPLICATION_JSON).content("{\"amountCents\": 1000}"))
                .andExpect(status().isBadRequest()); // no Idempotency-Key header
        mvc.perform(postCharge(" ", KEY, 1_000)).andExpect(status().isBadRequest()); // blank merchant
        mvc.perform(post("/charges").header("Idempotency-Key", KEY).contentType(MediaType.APPLICATION_JSON).content("{\"amountCents\": 1000}"))
                .andExpect(status().isBadRequest()); // no Merchant-Id header
        mvc.perform(post("/charges").header("Merchant-Id", MERCHANT).header("Idempotency-Key", KEY).contentType(MediaType.APPLICATION_JSON).content("{oops"))
                .andExpect(status().isBadRequest()); // not JSON

        verifyNoInteractions(chargeService);
    }

    // A key that's busy is 409, so the client retries shortly; the reason is in the problem detail
    @Test
    void keyInProgressIs409() throws Exception {
        when(chargeService.charge(anyString(), anyString(), anyLong(), any(Priority.class))).thenThrow(
                new IdempotencyConflict(IdempotencyConflict.Reason.IN_PROGRESS, "still in progress"));

        mvc.perform(postCharge(KEY, 1_000))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.detail").value("still in progress"));
    }

    // A key reused for another amount is a client bug, 422, so the client must not just retry
    @Test
    void keyReusedForDifferentRequestIs422() throws Exception {
        when(chargeService.charge(anyString(), anyString(), anyLong(), any(Priority.class))).thenThrow(
                new IdempotencyConflict(IdempotencyConflict.Reason.DIFFERENT_REQUEST, "different amount"));

        mvc.perform(postCharge(KEY, 1_000))
                .andExpect(status().isUnprocessableContent())
                .andExpect(jsonPath("$.detail").value("different amount"));
    }

    // GET answers 200 with what's known about a key, even when that's still UNKNOWN
    @Test
    void statusOfKnownKeyIs200() throws Exception {
        when(chargeService.status(MERCHANT, KEY)).thenReturn(Optional.of(charge(ChargeOutcome.UNKNOWN, null, true)));

        mvc.perform(get("/charges/{key}", KEY).header("Merchant-Id", MERCHANT))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.outcome").value("UNKNOWN"));
    }

    // GET for a key that was never used is 404
    @Test
    void statusOfUnknownKeyIs404() throws Exception {
        when(chargeService.status(MERCHANT, "nope")).thenReturn(Optional.empty());

        mvc.perform(get("/charges/{key}", "nope").header("Merchant-Id", MERCHANT))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
    }

    // GET needs to know whose key it is, so without Merchant-Id it's a 400 and the service is never asked
    @Test
    void statusWithoutMerchantIs400() throws Exception {
        
        // Merchant-Id must be 1-255 characters; anything else is a client bug (400)
        mvc.perform(get("/charges/{key}", KEY)).andExpect(status().isBadRequest());
        mvc.perform(get("/charges/{key}", KEY).header("Merchant-Id", " ")).andExpect(status().isBadRequest());

        // Merchant-Id must be 1-255 characters; anything else is a client bug (400)
        verifyNoInteractions(chargeService);
    }

    private static MockHttpServletRequestBuilder postCharge(String key, long amountCents) {
        return postCharge(MERCHANT, key, amountCents);
    }

    private static MockHttpServletRequestBuilder postCharge(String merchant, String key, long amountCents) {
        return post("/charges")
                .header("Merchant-Id", merchant)
                .header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"amountCents\": " + amountCents + "}");
    }

    private static Charge charge(ChargeOutcome outcome, String reference, boolean replayed) {
        return new Charge(outcome, "provider-a", reference, Duration.ofMillis(80), replayed);
    }
}
