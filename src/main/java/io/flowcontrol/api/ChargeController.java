package io.flowcontrol.api;

import io.flowcontrol.engine.BatchQueue;
import io.flowcontrol.engine.ChargeService;
import io.flowcontrol.engine.ChargeService.Charge;
import io.flowcontrol.engine.ChargeService.IdempotencyConflict;
import io.flowcontrol.limit.Priority;
import io.flowcontrol.provider.ChargeOutcome;
import java.time.Duration;
import java.util.Optional;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** The HTTP entry point: POST /charges charges at most once per Idempotency-Key; GET /charges/{key} says what happened. */
@RestController
@RequestMapping("/charges")
public class ChargeController {

    // Same limit as common payment APIs; keys are usually UUIDs
    private static final int MAX_KEY_LENGTH = 255;

    /** The JSON body of POST /charges, e.g. {"amountCents": 1000} for $10.00. */
    public record ChargeRequest(long amountCents) {}

    /** The JSON answer: what happened, where, and how long the caller waited. */
    public record ChargeResponse(ChargeOutcome outcome, String provider, String reference, long latencyMs) {}

    /** The answer to a batch charge accepted into the queue: check later with GET /charges/{key}. */
    public record Queued(String status, String key) {}

    private final ChargeService chargeService;
    private final ObjectProvider<BatchQueue> batchQueue; // there only when flowcontrol.batch-queue is kafka

    // Constructor injection: Spring passes in the beans, so the fields can stay final
    public ChargeController(ChargeService chargeService, ObjectProvider<BatchQueue> batchQueue) {
        this.chargeService = chargeService;
        this.batchQueue = batchQueue;
    }

    @PostMapping
    public ResponseEntity<?> charge(@RequestHeader("Merchant-Id") String merchant, @RequestHeader("Idempotency-Key") String key,
                                                 @RequestHeader(value = "Payment-Priority", defaultValue = "interactive") String priority,
                                                 @RequestBody ChargeRequest request) throws InterruptedException {

        // Validate the request before doing any work, so the caller gets a fast answer for bad requests
        requireHeader("Merchant-Id", merchant); // who is charging (in a real API this comes from authentication)
        requireHeader("Idempotency-Key", key);

        // The amount must be positive; a zero or negative charge is a client bug (400)
        if (request.amountCents() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "amountCents must be positive");
        }

        // Not "Priority": that standard header (RFC 9218) is sent by browsers and means something else
        Priority urgency;
        try {
            urgency = Priority.parse(priority);
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Payment-Priority must be interactive or batch");
        }

        // Batch with a queue: answer from the record if the key is known, else queue it (202) for the consumers to charge
        BatchQueue queue = batchQueue.getIfAvailable();
        if (urgency == Priority.BATCH && queue != null) {
            Optional<Charge> known = chargeService.status(merchant, key);
            if (known.isPresent()) {
                return respond(merchant, known.get());
            }
            if (!queue.enqueue(merchant, key, request.amountCents())) {
                ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "batch queue unavailable; retry with the same key");
                return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).header(HttpHeaders.RETRY_AFTER, "1").body(problem);
            }
            return ResponseEntity.accepted().body(new Queued("QUEUED", key));
        }

        // The service routes and charges, or replays the stored result if this key was seen before
        return respond(merchant, chargeService.charge(merchant, key, request.amountCents(), urgency));
    }

    // The status code tells the client what to do; Idempotent-Replayed says whether it's a stored answer
    private ResponseEntity<ChargeResponse> respond(String merchant, Charge charge) {
        ResponseEntity.BodyBuilder response = ResponseEntity.status(statusFor(charge.outcome()))
                .header("Idempotent-Replayed", String.valueOf(charge.replayed()));

        // Retry-After is in whole seconds, so round up: telling the client to come back too early just gets another 429
        if (charge.outcome() == ChargeOutcome.THROTTLED) {
            response.header(HttpHeaders.RETRY_AFTER, String.valueOf(Math.max(1, ceilSeconds(chargeService.retryAfter(merchant)))));
        }

        return response.body(toResponse(charge));
    }

    // Look up what happened to one of this merchant's charges, e.g. after an UNKNOWN; 404 if this merchant never used the key
    @GetMapping("/{key}")
    public ChargeResponse status(@RequestHeader("Merchant-Id") String merchant, @PathVariable("key") String key) {
        
        requireHeader("Merchant-Id", merchant);

        return chargeService.status(merchant, key)
                .map(ChargeController::toResponse)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "no charge with key " + key));
    }

    // Headers that identify things must be 1-255 characters; anything else is a client bug (400)
    private static void requireHeader(String name, String value) {
        
        // Validate the header before using it, so a bad request is refused fast and never reaches the service
        if (value.isBlank() || value.length() > MAX_KEY_LENGTH) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, name + " must be 1-" + MAX_KEY_LENGTH + " characters");
        }
    }

    private static long ceilSeconds(Duration duration) {
        return (duration.toNanos() + 999_999_999) / 1_000_000_000;
    }

    private static ChargeResponse toResponse(Charge charge) {
        return new ChargeResponse(charge.outcome(), charge.provider(), charge.reference(), charge.latency().toMillis());
    }

    // A key that's busy is a timing problem (409, retry later); a key reused for another request is a client bug (422)
    @ExceptionHandler
    ProblemDetail onIdempotencyConflict(IdempotencyConflict e) {
        HttpStatus status = switch (e.reason()) {
            case IN_PROGRESS -> HttpStatus.CONFLICT;
            case DIFFERENT_REQUEST -> HttpStatus.UNPROCESSABLE_CONTENT;
        };

        return ProblemDetail.forStatusAndDetail(status, e.getMessage());
    }

    // The idempotency store (Redis) can't be reached: fail closed, never charge without a record. Same key, retry later
    @ExceptionHandler
    ResponseEntity<ProblemDetail> onStoreUnavailable(DataAccessException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "idempotency store unavailable; retry with the same key");
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).header(HttpHeaders.RETRY_AFTER, "1").body(problem);
    }

    // The HTTP status tells the client what to do next; no default, so a new outcome won't compile until it's mapped
    private static HttpStatus statusFor(ChargeOutcome outcome) {
        return switch (outcome) {
            case APPROVED -> HttpStatus.CREATED;              // 201: the charge exists now
            case DECLINED -> HttpStatus.PAYMENT_REQUIRED;     // 402: final, don't retry
            case FAILED -> HttpStatus.BAD_GATEWAY;            // 502: the provider broke, nothing charged, safe to retry
            case REJECTED -> HttpStatus.SERVICE_UNAVAILABLE;  // 503: too busy, nothing charged, retry later
            case THROTTLED -> HttpStatus.TOO_MANY_REQUESTS;   // 429: over our limit, nothing charged, retry after Retry-After
            case UNKNOWN -> HttpStatus.ACCEPTED;              // 202: may still go through, don't treat as failed
        };
    }
}
