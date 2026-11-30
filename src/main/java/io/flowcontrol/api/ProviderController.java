package io.flowcontrol.api;

import io.flowcontrol.FlowControlConfig.Providers;
import io.flowcontrol.provider.Provider;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** GET /providers: each provider's live health, as the routers see it. */
@RestController
@RequestMapping("/providers")
public class ProviderController {

    /** One provider's numbers; latency and error rate are moving averages over roughly the last 20 charges. */
    public record ProviderHealth(String id, int inFlight, int queued, boolean full, long latencyMs, double errorRate, long charges) {}

    private final Providers providers;

    public ProviderController(Providers providers) {
        this.providers = providers;
    }

    @GetMapping
    public List<ProviderHealth> health() {
        return providers.all().stream().map(ProviderController::toHealth).toList();
    }

    private static ProviderHealth toHealth(Provider provider) {
        Provider.Stats stats = provider.stats();
        return new ProviderHealth(provider.getId(), stats.inFlight(), stats.queued(), stats.full(), stats.latency().toMillis(), stats.errorRate(), stats.samples());
    }
}
