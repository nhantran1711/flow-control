package io.flowcontrol.api;

import io.flowcontrol.FlowControlConfig;
import io.flowcontrol.provider.ChargeOutcome;
import io.flowcontrol.provider.ChargeResult;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
import java.time.Duration;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** The HTTP entry point: POST /charges picks a provider through the router and charges it. */
@RestController
@RequestMapping("/charges")
public class ChargeController {

    /** The JSON body of POST /charges, e.g. {"amountCents": 1000} for $10.00. */
    public record ChargeRequest(long amountCents) {}



    /** The JSON answer: what happened, where, and how long the caller waited. */
    public record ChargeResponse(ChargeOutcome outcome, String provider, String reference, long latencyMs) {}




    private final Router router;
    private final Duration timeout;

    // Constructor injection: Spring passes in the beans, so the fields can stay final
    public ChargeController(Router router, FlowControlConfig.Settings settings) {
        
        this.router = router;
        this.timeout = settings.timeout();

    }

    @PostMapping
    public ResponseEntity<ChargeResponse> charge(@RequestBody ChargeRequest request) throws InterruptedException {
        if (request.amountCents() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "amountCents must be positive");
        }

        // Pick a provider through the router, then charge it. The provider may be busy or slow, so the caller may give up before it answers.
        SimulatedProvider provider = router.pick();
        ChargeResult result = provider.charge(request.amountCents(), timeout);

        // The HTTP status tells the client what to do next; no default, so a new outcome won't compile until it's mapped
        ChargeResponse body = new ChargeResponse(result.outcome(), provider.getId(), result.reference(), result.latency().toMillis());
        
        
        return ResponseEntity.status(statusFor(result.outcome())).body(body);
    }

    // The HTTP status tells the client what to do next; no default, so a new outcome won't compile until it's mapped
    private static HttpStatus statusFor(ChargeOutcome outcome) {
        return switch (outcome) {
            case APPROVED -> HttpStatus.CREATED;              // 201: the charge exists now
            case DECLINED -> HttpStatus.PAYMENT_REQUIRED;     // 402: final, don't retry
            case FAILED -> HttpStatus.BAD_GATEWAY;            // 502: the provider broke, nothing charged, safe to retry
            case REJECTED -> HttpStatus.SERVICE_UNAVAILABLE;  // 503: too busy, nothing charged, retry later
            case UNKNOWN -> HttpStatus.ACCEPTED;              // 202: may still go through, don't treat as failed
        };
    }
}
