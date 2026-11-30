package io.flowcontrol.provider;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** HttpProvider against a scripted HTTP server: what each network result becomes. */
class HttpProviderTest {

    private static final String APPROVED = "{\"outcome\":\"APPROVED\",\"reference\":\"provider-a_1\",\"latencyMs\":80}";

    /** What the scripted server does with one request. */
    private interface Script {
        void handle(HttpExchange exchange) throws Exception;
    }

    private final CountDownLatch release = new CountDownLatch(1); // holds a "slow" answer until the test ends
    private volatile Script script;
    private volatile String seenKey;
    private volatile String seenBody;
    private HttpServer server;
    private HttpProvider provider;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor()); // a held answer doesn't block the next request
        server.createContext("/sim/provider-a/charges", exchange -> {
            try (exchange) {
                seenKey = exchange.getRequestHeaders().getFirst("Idempotency-Key");
                seenBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                script.handle(exchange);
            } catch (Exception e) {
                // the client gave up and closed the connection
            }
        });
        server.start();
        provider = new HttpProvider("provider-a", URI.create("http://localhost:" + server.getAddress().getPort()));
    }

    @AfterEach
    void stop() {
        release.countDown();
        provider.close();
        server.stop(0);
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length); // -1 = no body
        
        // The body is written after the headers, so a client that gives up after the headers but before the body sees a connection reset and treats it as UNKNOWN
        if (bytes.length > 0) {
            exchange.getResponseBody().write(bytes);
        }
    }

    @Test
    void anAnswerIsReadAndTheKeyAndAmountAreSent() throws Exception {
        script = exchange -> respond(exchange, 200, APPROVED);

        ChargeResult result = provider.charge("8:shop-a:order/7", 1500, Duration.ofSeconds(2));

        assertEquals(ChargeOutcome.APPROVED, result.outcome());
        assertEquals("provider-a_1", result.reference());
        assertEquals("8:shop-a:order/7", seenKey);
        assertEquals("{\"amountCents\":1500}", seenBody);
    }

    @Test
    void noAnswerInTimeIsUnknownAndTheCallerWaitsOnlyItsTimeout() throws Exception {
        script = exchange -> release.await(5, TimeUnit.SECONDS); // received, then silent

        ChargeResult result = provider.charge("k", 100, Duration.ofMillis(150));

        assertEquals(ChargeOutcome.UNKNOWN, result.outcome());
        assertTrue(result.latency().toMillis() < 1000, "waited " + result.latency().toMillis() + " ms for a 150 ms timeout");
    }

    @Test
    void nothingListeningIsFailedBecauseNothingWasSent() throws Exception {
        int closedPort;
        try (ServerSocket socket = new ServerSocket(0)) {
            closedPort = socket.getLocalPort(); // free now, and nobody listens once it's closed
        }
        try (HttpProvider nowhere = new HttpProvider("provider-a", URI.create("http://localhost:" + closedPort))) {
            assertEquals(ChargeOutcome.FAILED, nowhere.charge("k", 100, Duration.ofSeconds(2)).outcome());
        }
    }

    @Test
    void aServerErrorIsUnknownBecauseItMayHaveCharged() throws Exception {
        script = exchange -> respond(exchange, 500, "");

        assertEquals(ChargeOutcome.UNKNOWN, provider.charge("k", 100, Duration.ofSeconds(2)).outcome());
    }

    @Test
    void aRefusedRequestIsOurBugNotAPaymentAnswer() {
        script = exchange -> respond(exchange, 400, "{\"detail\":\"bad request\"}");

        assertThrows(IllegalStateException.class, () -> provider.charge("k", 100, Duration.ofSeconds(2)));
    }

    @Test
    void noTimeLeftIsNeverSent() throws Exception {
        script = exchange -> respond(exchange, 200, APPROVED);

        assertEquals(ChargeOutcome.REJECTED, provider.charge("k", 100, Duration.ZERO).outcome());
        assertNull(seenKey);
    }

    @Test
    void lookupReadsTheProvidersAnswer() {
        script = exchange -> respond(exchange, 200, APPROVED);

        Optional<ChargeResult> found = provider.lookup("k");

        assertEquals(ChargeOutcome.APPROVED, found.orElseThrow().outcome());
        assertEquals("provider-a_1", found.orElseThrow().reference());
        assertEquals("k", seenKey);
    }

    @Test
    void onlyTheProvidersOwnEmpty404MeansNeverArrived() {
        script = exchange -> respond(exchange, 404, "");
        assertEquals(Optional.empty(), provider.lookup("k"));

        script = exchange -> respond(exchange, 404, "<html>Not Found</html>"); // a wrong URL or a proxy, not the provider's answer
        assertEquals(ChargeOutcome.UNKNOWN, provider.lookup("k").orElseThrow().outcome());
    }

    @Test
    void aLookupThatCantBeAnsweredStaysUnknown() {
        script = exchange -> respond(exchange, 503, "");
        assertEquals(ChargeOutcome.UNKNOWN, provider.lookup("k").orElseThrow().outcome());

        server.stop(0); // provider service down
        assertEquals(ChargeOutcome.UNKNOWN, provider.lookup("k").orElseThrow().outcome());
    }
}
