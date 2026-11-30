package io.flowcontrol.provider;

import io.flowcontrol.provider.SimulatorServer.Answer;
import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.Optional;
import tools.jackson.databind.json.JsonMapper;

/** A provider reached over HTTP (SimulatorServer's API): no connection means nothing was sent (FAILED), no answer after sending means UNKNOWN. */
public final class HttpProvider implements Provider {

    // Not connected means not sent, so a short limit here is safe and frees the caller's time for a retry
    private static final Duration CONNECT_TIMEOUT = Duration.ofMillis(100);
    private static final Duration LOOKUP_TIMEOUT = Duration.ofSeconds(1);
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final String id;
    private final URI charges;
    private final HttpClient client; // keeps connections open between calls (a pool), so most charges skip the TCP handshake

    public HttpProvider(String id, URI baseUrl) {
        this.id = id;
        this.charges = baseUrl.resolve("/sim/" + id + "/charges");
        this.client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(CONNECT_TIMEOUT).build();
    }

    @Override
    public String getId() {
        return id;
    }

    @Override
    public ChargeResult charge(String idempotencyKey, long amountCents, Duration timeout) throws InterruptedException {
        long start = System.nanoTime();
        if (!timeout.isPositive()) {
            return new ChargeResult(ChargeOutcome.REJECTED, null, Duration.ZERO); // no time left to send it, so it isn't sent
        }

        HttpRequest request = HttpRequest.newBuilder(charges)
                .timeout(timeout) // the whole wait for the answer; past it we stop listening, the provider doesn't stop working
                .header("Idempotency-Key", idempotencyKey)
                .header("Content-Type", "application/json")
                .POST(BodyPublishers.ofString("{\"amountCents\":" + amountCents + "}"))
                .build();
        try {
            HttpResponse<String> response = client.send(request, BodyHandlers.ofString());
            
            // The provider's answer is the only thing that matters: it may have charged, or not, or not know. The caller's wait is measured from before sending to after receiving, including network time.
            if (response.statusCode() == 200) {
                Answer answer = JSON.readValue(response.body(), Answer.class);
                return new ChargeResult(answer.outcome(), answer.reference(), since(start)); // the caller's wait, network included
            }

            // The provider's answer is the only thing that matters: it may have charged, or not, or not know. The caller's wait is measured from before sending to after receiving, including network time.
            if (response.statusCode() >= 500) {
                return unknown(start); // it broke after receiving the request, maybe after charging
            }
            throw new IllegalStateException("provider " + id + " refused our request: HTTP " + response.statusCode()); // our bug, not a payment answer

        } catch (HttpConnectTimeoutException | ConnectException e) {
            return new ChargeResult(ChargeOutcome.FAILED, null, since(start)); // never connected, so never sent: safe to retry
        } catch (IOException e) {
            return unknown(start); // sent, then no answer in time or the connection broke: it may have been charged
        }
    }

    // What the provider knows about this key: empty only when it says so itself; any doubt stays UNKNOWN so it's asked again later
    @Override
    public Optional<ChargeResult> lookup(String idempotencyKey) {
        HttpRequest request = HttpRequest.newBuilder(charges).timeout(LOOKUP_TIMEOUT).header("Idempotency-Key", idempotencyKey).GET().build();
        try {
            HttpResponse<String> response = client.send(request, BodyHandlers.ofString());
            if (response.statusCode() == 200) {
                Answer answer = JSON.readValue(response.body(), Answer.class);
                return Optional.of(new ChargeResult(answer.outcome(), answer.reference(), Duration.ofMillis(answer.latencyMs())));
            }
            // "Never arrived" frees the key for a new charge, so only the provider's own empty 404 counts, not a wrong URL or a proxy's error page
            if (response.statusCode() == 404 && response.body().isEmpty()) {
                return Optional.empty();
            }
        } catch (IOException e) {
            // couldn't ask: still unknown
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return Optional.of(new ChargeResult(ChargeOutcome.UNKNOWN, null, Duration.ZERO));
    }

    // Waits for requests still in flight, then closes the pooled connections
    @Override
    public void close() {
        client.close();
    }

    private static ChargeResult unknown(long startNanos) {
        return new ChargeResult(ChargeOutcome.UNKNOWN, null, since(startNanos));
    }

    private static Duration since(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos);
    }
}
