package io.flowcontrol;

import io.flowcontrol.control.Controller;
import io.flowcontrol.control.Membership;
import io.flowcontrol.engine.AttemptStore;
import io.flowcontrol.engine.ChargeService;
import io.flowcontrol.engine.RedisAttemptStore;
import io.flowcontrol.limit.Admission;
import io.flowcontrol.limit.CircuitBreaker;
import io.flowcontrol.limit.RedisAdmission;
import io.flowcontrol.provider.HttpProvider;
import io.flowcontrol.provider.Provider;
import io.flowcontrol.provider.SimulatedProvider;
import io.flowcontrol.routing.Router;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.ToDoubleFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Creates the shared providers and router from the `flowcontrol` settings in application.yml. */
@Configuration
@EnableConfigurationProperties(FlowControlConfig.Settings.class)
public class FlowControlConfig {

    // The logger is used to report the providers that were created from the settings, so the user can see what the system is doing.
    private static final Logger log = LoggerFactory.getLogger(FlowControlConfig.class);

    /** The `flowcontrol:` block of application.yml; the compact constructor stops startup if it's invalid. */
    @ConfigurationProperties("flowcontrol")
    public record Settings(Duration timeout, Duration maxQueueWait, double declineRate, int globalLimitPerSecond, int merchantLimitPerSecond, Router.Strategy routing, boolean spillover, Retry retry, Reconcile reconcile, ControllerSettings controller, List<ProviderSpec> providers, URI simulatorUrl, int instances) {

        public Settings {
            Objects.requireNonNull(timeout, "flowcontrol.timeout");
            Objects.requireNonNull(maxQueueWait, "flowcontrol.max-queue-wait");
            Objects.requireNonNull(routing, "flowcontrol.routing");
            Objects.requireNonNull(retry, "flowcontrol.retry");
            Objects.requireNonNull(reconcile, "flowcontrol.reconcile");
            controller = controller == null ? ControllerSettings.OFF : controller; // left out of the yml: observe only

            // Missing from the yml binds as 0, which would refuse every charge, so fail at startup instead
            if (globalLimitPerSecond < 1) {
                throw new IllegalArgumentException("flowcontrol.global-limit-per-second must be at least 1");
            }
            if (merchantLimitPerSecond < 1) {
                throw new IllegalArgumentException("flowcontrol.merchant-limit-per-second must be at least 1");
            }

            // Immutable copy of the list, so nobody can change the settings after startup
            if (providers == null || providers.isEmpty()) {
                throw new IllegalArgumentException("flowcontrol.providers is empty");
            }

            providers = List.copyOf(providers); // immutable, so nobody can change the settings after startup

            // How many instances share the providers; left out of the yml binds as 0, meaning just this one
            if (instances < 0) {
                throw new IllegalArgumentException("flowcontrol.instances cannot be negative");
            }
            instances = Math.max(1, instances);
        }
    }

    /** `flowcontrol.retry`: how many times a FAILED charge is tried again, how long to wait first, and the budget: retries as a share of charges. */
    public record Retry(int maxRetries, Duration baseDelay, Duration maxDelay, double budget) {

        public static final Retry NONE = new Retry(0, Duration.ofMillis(1), Duration.ofMillis(1), 1);

        public Retry {
            Objects.requireNonNull(baseDelay, "flowcontrol.retry.base-delay");
            Objects.requireNonNull(maxDelay, "flowcontrol.retry.max-delay");


            if (maxRetries < 0) {
                throw new IllegalArgumentException("flowcontrol.retry.max-retries cannot be negative");
            }
            if (!(budget > 0)) {
                throw new IllegalArgumentException("flowcontrol.retry.budget must be positive (0.1 = retries up to 10% of charges)");
            }
            if (!baseDelay.isPositive() || maxDelay.compareTo(baseDelay) < 0) {
                throw new IllegalArgumentException("flowcontrol.retry needs 0 < base-delay <= max-delay");
            }
        }

        // Exponential backoff with jitter: cap = min(max, base x 2^retry), then a random wait between cap / 2 and cap (random is 0..1)
        public Duration delay(int retry, double random) {
            long cap = Math.min(maxDelay.toNanos(), baseDelay.toNanos() << Math.min(retry, 30));
            return Duration.ofNanos(cap / 2 + (long) (random * (cap / 2)));
        }
    }

    /** `flowcontrol.controller`: whether the control loop may change provider rates (AIMD), or only observes. */
    public record ControllerSettings(boolean adaptiveRates) {

        public static final ControllerSettings OFF = new ControllerSettings(false);
    }

    /** `flowcontrol.reconcile`: how soon an UNKNOWN is first looked up, the longest gap between lookups, and when to give up on it. */
    public record Reconcile(Duration firstCheck, Duration maxInterval, Duration giveUpAfter) {

        public static final Reconcile DEFAULT = new Reconcile(Duration.ofMillis(100), Duration.ofSeconds(2), Duration.ofSeconds(60));

        public Reconcile {
            Objects.requireNonNull(firstCheck, "flowcontrol.reconcile.first-check");
            Objects.requireNonNull(maxInterval, "flowcontrol.reconcile.max-interval");
            Objects.requireNonNull(giveUpAfter, "flowcontrol.reconcile.give-up-after");
            if (!firstCheck.isPositive() || maxInterval.compareTo(firstCheck) < 0 || giveUpAfter.compareTo(firstCheck) < 0) {
                throw new IllegalArgumentException("flowcontrol.reconcile needs 0 < first-check <= max-interval and first-check <= give-up-after");
            }
        }

        // The wait before lookup number `n` (0 = the first): first-check, doubling each time, at most max-interval
        public Duration interval(int n) {
            return Duration.ofNanos(Math.min(maxInterval.toNanos(), firstCheck.toNanos() << Math.min(n, 30)));
        }
    }

    /** One entry under `flowcontrol.providers`. */
    public record ProviderSpec(String id, int capacityPerSecond, Duration meanLatency, double failureRate, double feePercent) {

        public ProviderSpec {
            Objects.requireNonNull(id, "provider id");
            Objects.requireNonNull(meanLatency, id + ".mean-latency");
            if (capacityPerSecond < 1)  { 
                throw new IllegalArgumentException(id + ".capacity-per-second must be at least 1");
            }
            if (feePercent < 0) {
                throw new IllegalArgumentException(id + ".fee-percent cannot be negative");
            }
        }

        // The rate to feed a provider through a queue: 90%, because one kept at 100% builds its own queue and times out (measured)
        public int queueRatePerSecond() {
            return Math.max(1, (int) (capacityPerSecond * 0.9));
        }

        // How long a charge needs at this provider: 2 x mean is about its P99 latency when it isn't saturated
        public Duration serviceTime() {
            return meanLatency.multipliedBy(2);
        }

        // How many requests it can hold when fed through its queue, by Little's law: being worked on (rate x latency) plus the line (rate x slack)
        public int slots(Duration timeout) {
            double working = queueRatePerSecond() * meanLatency.toNanos() / 1e9;
            double waiting = Math.max(0, queueRatePerSecond() * timeout.minus(serviceTime()).toNanos() / 1e9);
            return Math.max(1, (int) Math.round(working + waiting));
        }

        // The weight a router uses: what it can hold for load-aware routers, its rate for the rest
        public int weightFor(Router.Strategy strategy, Duration timeout) {
            return strategy.loadAware() ? slots(timeout) : capacityPerSecond;
        }
    }

    /** All providers as one bean; Spring calls close() on shutdown, which waits for their leftover work. */
    public record Providers(List<Provider> all, CircuitBreaker.Group breakers) implements AutoCloseable {

        @Override
        public void close() {
            all.forEach(Provider::close);
        }
    }

    @Bean
    Providers providers(Settings settings) {
        List<Provider> all = new ArrayList<>();
        CircuitBreaker.Group breakers = new CircuitBreaker.Group(); // at least one provider always stays in service

        // Create a provider for each entry in the settings, and log what was created so the user can see it
        for (ProviderSpec spec : settings.providers()) {
            // In this process, or the shared provider service (step 37) when flowcontrol.simulator-url is set
            Provider provider = settings.simulatorUrl() == null
                    ? SimulatedProvider.withCapacity(spec.id(), spec.capacityPerSecond(), spec.meanLatency(), spec.failureRate(), settings.declineRate(), settings.maxQueueWait())
                    : new HttpProvider(spec.id(), settings.simulatorUrl());
            // Never send more than it can handle; a burst waits in line while there's still time to finish
            // Measured inside the limit (only what was really sent); the breaker outside it, so an open breaker refuses before queueing
            // Each of N instances feeds the provider 1/N of the rate, so together they stay at 90% (split, not shared: no Redis on every send)
            int rate = Math.max(1, spec.queueRatePerSecond() / settings.instances());
            all.add(provider.measured().queuedTo(rate, settings.timeout(), spec.serviceTime()).guarded(breakers));
            log.info("Provider {}: {} req/s, mean {} ms, failure rate {}, at {}", spec.id(), spec.capacityPerSecond(), spec.meanLatency().toMillis(), spec.failureRate(), settings.simulatorUrl() == null ? "in process" : settings.simulatorUrl());
        }

        return new Providers(List.copyOf(all), breakers);
    }

    // flowcontrol.idempotency-store: memory (default) keeps keys in this process; redis shares them across instances and restarts
    @Bean
    @ConditionalOnProperty(name = "flowcontrol.idempotency-store", havingValue = "memory", matchIfMissing = true)
    AttemptStore memoryAttemptStore() {
        log.info("Idempotency records: in memory (this instance only, lost on restart)");
        return new AttemptStore.InMemory();
    }

    @Bean
    @ConditionalOnProperty(name = "flowcontrol.idempotency-store", havingValue = "redis")
    AttemptStore redisAttemptStore(StringRedisTemplate redis, Providers providers) {
        log.info("Idempotency records: in Redis (shared by every instance)");
        return new RedisAttemptStore(redis, providers.all());
    }

    // flowcontrol.limit-store: local (default) gives this instance its own buckets; redis shares them, so N instances admit the limit once
    @Bean
    @ConditionalOnProperty(name = "flowcontrol.limit-store", havingValue = "local", matchIfMissing = true)
    Admission localAdmission(Settings settings) {
        log.info("Limits: local to this instance ({}/s global, {}/s per merchant)", settings.globalLimitPerSecond(), settings.merchantLimitPerSecond());
        return new Admission.Local(settings.globalLimitPerSecond(), settings.merchantLimitPerSecond());
    }

    @Bean
    @ConditionalOnProperty(name = "flowcontrol.limit-store", havingValue = "redis")
    Admission redisAdmission(StringRedisTemplate redis, Settings settings) {
        log.info("Limits: shared in Redis ({}/s global, {}/s per merchant, across all instances)", settings.globalLimitPerSecond(), settings.merchantLimitPerSecond());
        return new RedisAdmission(redis, settings.globalLimitPerSecond(), settings.merchantLimitPerSecond());
    }

    // With limits in Redis, the provider limits follow the instances alive instead of the configured count (step 44)
    @Bean
    @ConditionalOnProperty(name = "flowcontrol.limit-store", havingValue = "redis")
    Membership membership(StringRedisTemplate redis, Providers providers, Settings settings) {
        List<Membership.Shared> shared = new ArrayList<>();
        for (int i = 0; i < providers.all().size(); i++) {
            shared.add(new Membership.Shared(providers.all().get(i), settings.providers().get(i).queueRatePerSecond()));
        }
        log.info("Provider limits: split by the instances alive (heartbeats in Redis), {} until the first heartbeat", settings.instances());
        return new Membership(redis, shared, settings.instances());
    }

    // The router named in flowcontrol.routing, weighted to suit it (settings and providers are in the same order)
    @Bean
    Router router(Providers providers, Settings settings) {
        List<Router.Weighted> weighted = new ArrayList<>();

        // Build the weighted list in the same order as the settings, so the user can see which provider is which weight
        for (int i = 0; i < providers.all().size(); i++) {
            ProviderSpec spec = settings.providers().get(i);
            weighted.add(new Router.Weighted(providers.all().get(i), spec.weightFor(settings.routing(), settings.timeout()), spec.feePercent(), spec.meanLatency()));
        }

        
        log.info("Routing: {}", settings.routing());
        return Router.create(settings.routing(), weighted, settings.timeout());
    }

    // The control loop over every provider, each judged against its configured mean latency (settings and providers in the same order)
    @Bean
    Controller controller(Providers providers, Settings settings, ChargeService chargeService) {
        List<Controller.Controlled> controlled = new ArrayList<>();

        // Build the controlled list in the same order as the settings, so the user can see which provider is which latency
        for (int i = 0; i < providers.all().size(); i++) {
            controlled.add(new Controller.Controlled(providers.all().get(i), settings.providers().get(i).meanLatency(), settings.providers().get(i).capacityPerSecond()));
        }
        
        // In systemic trouble: hold the breakers (nobody is cut off) and pause retries (they'd spend capacity everyone is short of)
        return new Controller(controlled, settings.controller().adaptiveRates(),
                List.of(providers.breakers()::hold, chargeService::pauseRetries));
    }

    // The gauges are registered in the registry, so they can be scraped by Prometheus or read by Micrometer. Each gauge reads the latest tick from the controller, so it shows the current state of the system.
    @Bean
    MeterBinder flowControlGauges(Providers providers, Controller controller, ChargeService chargeService, ObjectProvider<Membership> membership) {
        return registry -> {
            for (int i = 0; i < providers.all().size(); i++) {
                int at = i;
                Provider provider = providers.all().get(i);
                ToDoubleFunction<ToDoubleFunction<Controller.ProviderView>> latest = read -> {
                    List<Controller.ProviderView> views = controller.latest().providers();
                    return at < views.size() ? read.applyAsDouble(views.get(at)) : Double.NaN; // NaN before the first tick
                };
                gauge(registry, "flowcontrol.provider.rate", provider, latest, Controller.ProviderView::rate, "charges/s this instance may send it");
                gauge(registry, "flowcontrol.provider.throughput", provider, latest, Controller.ProviderView::perSecond, "charges/s measured");
                gauge(registry, "flowcontrol.provider.latency.ratio", provider, latest, Controller.ProviderView::latencyRatio, "smoothed latency / normal");
                gauge(registry, "flowcontrol.provider.error.rate", provider, latest, Controller.ProviderView::errorRate, "smoothed share failing");
                gauge(registry, "flowcontrol.provider.in.flight", provider, latest, Controller.ProviderView::inFlight, "sent, not answered yet");
                gauge(registry, "flowcontrol.provider.queued", provider, latest, Controller.ProviderView::queued, "waiting in our line for it");
                Gauge.builder("flowcontrol.provider.breaker.open", provider,
                                p -> p instanceof Provider.Guarded g && g.breaker().state() != CircuitBreaker.State.CLOSED ? 1 : 0)
                        .tag("provider", provider.getId()).description("1 while its breaker is open or half-open").register(registry);
            }
            Gauge.builder("flowcontrol.systemic", controller, c -> c.latest().systemic() ? 1 : 0).description("1 in systemic mode").register(registry);
            Gauge.builder("flowcontrol.unknowns.open", chargeService, ChargeService::openUnknowns).description("UNKNOWNs not reconciled yet").register(registry);
            Gauge.builder("flowcontrol.dead.letters", chargeService, ChargeService::deadLetterCount).description("UNKNOWNs given up on").register(registry);
            membership.ifAvailable(m -> Gauge.builder("flowcontrol.instances.alive", m, Membership::alive).description("instances heartbeating").register(registry));
        };
    }

    private static void gauge(MeterRegistry registry, String name, Provider provider, ToDoubleFunction<ToDoubleFunction<Controller.ProviderView>> latest,
                              ToDoubleFunction<Controller.ProviderView> read, String description) {
        Gauge.builder(name, () -> latest.applyAsDouble(read)).tag("provider", provider.getId()).description(description).register(registry);
    }
}
