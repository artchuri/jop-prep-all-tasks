package nip.edu.jobprep.ratelimit;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public final class RateLimitMetrics {
    static final String REQUEST_ATTRIBUTE = RateLimitMetrics.class.getName() + ".request";

    private final Map<ClientEndpoint, ClientMeters> clients = new HashMap<>();
    private final Map<HttpOutcome, Counter> httpOutcomes = new EnumMap<>(HttpOutcome.class);
    private final Map<String, Counter> outages = new HashMap<>();
    private final Map<String, Counter> outageStrategies;
    private final Counter incoming;
    private final Counter unauthorized;
    private final Counter redisErrorsReserve;
    private final Counter redisErrorsRefund;
    private final AtomicInteger inFlight = new AtomicInteger();
    private final Timer reserveSuccess;
    private final Timer reserveError;
    private final Timer refundSuccess;
    private final Timer refundError;

    public RateLimitMetrics(MeterRegistry meters, RateLimitProperties properties) {
        var endpoints = endpointIds(properties);
        for (var client : properties.clients()) {
            outages.put(client.name(), meters.counter("rate_limit_outage_total", "client", client.name()));
            for (String endpoint : endpoints) {
                var key = new ClientEndpoint(client.name(), endpoint);
                clients.put(key, newClientMeters(meters, key));
            }
        }

        for (var outcome : HttpOutcome.values()) {
            httpOutcomes.put(outcome, meters.counter("rate_limit_http_outcomes_total", "result", outcome.tag()));
        }
        this.outageStrategies = Map.of(
                "allow", meters.counter("rate_limit_outage_strategy_total", "strategy", "allow"),
                "reject", meters.counter("rate_limit_outage_strategy_total", "strategy", "reject"));
        this.incoming = meters.counter("rate_limit_incoming_total");
        this.unauthorized = meters.counter("rate_limit_unauthorized_total");
        this.redisErrorsReserve = meters.counter("rate_limit_redis_errors_total", "op", "reserve");
        this.redisErrorsRefund = meters.counter("rate_limit_redis_errors_total", "op", "refund");
        Gauge.builder("rate_limit_enabled", properties, p -> p.enabled() ? 1 : 0).register(meters);
        Gauge.builder("rate_limit_in_flight_reservations", inFlight, AtomicInteger::doubleValue).register(meters);
        this.reserveSuccess = evalTimer(meters, "reserve", "success");
        this.reserveError = evalTimer(meters, "reserve", "error");
        this.refundSuccess = evalTimer(meters, "refund", "success");
        this.refundError = evalTimer(meters, "refund", "error");
    }

    private static ClientMeters newClientMeters(MeterRegistry meters, ClientEndpoint key) {
        var responses = new EnumMap<HttpOutcome, Counter>(HttpOutcome.class);
        for (var outcome : HttpOutcome.values()) {
            if (outcome != HttpOutcome.UNAUTHORIZED) {
                responses.put(outcome, meters.counter("rate_limit_requests_total",
                        "client", key.client(), "endpoint", key.endpoint(), "result", outcome.tag()));
            }
        }

        var refundResults = new EnumMap<RateLimitScripts.RefundResult, Counter>(RateLimitScripts.RefundResult.class);
        for (var result : RateLimitScripts.RefundResult.values()) {
            refundResults.put(result, meters.counter("rate_limit_refund_results_total",
                    "client", key.client(), "endpoint", key.endpoint(),
                    "result", result.name().toLowerCase(Locale.ROOT)));
        }

        var usage = new AtomicReference<>(0.0);
        Gauge.builder("rate_limit_window_usage_ratio", usage, AtomicReference::get)
                .tag("client", key.client()).tag("endpoint", key.endpoint()).register(meters);

        return new ClientMeters(
                meters.counter("rate_limit_client_incoming_total", "client", key.client(), "endpoint", key.endpoint()),
                meters.counter("rate_limit_requests_total",
                        "client", key.client(), "endpoint", key.endpoint(), "result", "counted"),
                meters.counter("rate_limit_refunds_total", "client", key.client(), "endpoint", key.endpoint()),
                responses, refundResults, usage);
    }

    private static Set<String> endpointIds(RateLimitProperties properties) {
        Set<String> ids = new LinkedHashSet<>();
        for (var endpoint : properties.endpoints()) {
            ids.add(endpoint.id());
        }
        ids.add("default");
        return ids;
    }

    private static Timer evalTimer(MeterRegistry meters, String op, String outcome) {
        return Timer.builder("rate_limit_eval_seconds")
                .description("Redis EVAL latency for rate limiter operations")
                .tag("op", op).tag("outcome", outcome)
                .publishPercentileHistogram()
                .register(meters);
    }

    HttpRequest incoming() {
        incoming.increment();
        return new HttpRequest();
    }

    void identify(HttpRequest request, String client, String endpoint) {
        request.clientEndpoint = new ClientEndpoint(client, endpoint);
        clients.get(request.clientEndpoint).incoming().increment();
    }

    void rejected(HttpRequest request) {
        request.limiterRejected = true;
        clients.get(request.clientEndpoint).responses().get(HttpOutcome.REJECTED).increment();
    }

    void complete(HttpRequest request, int status, boolean aborted) {
        HttpOutcome outcome = HttpOutcome.of(request, status, aborted);
        httpOutcomes.get(outcome).increment();
        if (outcome == HttpOutcome.UNAUTHORIZED) {
            unauthorized.increment();
        }

        ClientMeters client = clients.get(request.clientEndpoint);
        if (client != null && !request.limiterRejected) {
            if (!aborted && (status == 404 || status == 405)) {
                client.counted().increment();
            } else {
                client.responses().get(outcome).increment();
            }
        }
    }

    void refund(String client, String endpoint, RateLimitScripts.RefundResult result) {
        ClientMeters clientMeters = clients.get(new ClientEndpoint(client, endpoint));
        clientMeters.refundResults().get(result).increment();
        if (result == RateLimitScripts.RefundResult.RETURNED) {
            clientMeters.refunds().increment();
        }
    }

    void outage(String client, String strategy) {
        outages.get(client).increment();
        outageStrategies.get(strategy).increment();
    }

    public void redisErrorReserve() { redisErrorsReserve.increment(); }

    public void redisErrorRefund() { redisErrorsRefund.increment(); }

    public void evalReserve(boolean failed, long nanos) {
        (failed ? reserveError : reserveSuccess).record(nanos, TimeUnit.NANOSECONDS);
    }

    public void evalRefund(boolean failed, long nanos) {
        (failed ? refundError : refundSuccess).record(nanos, TimeUnit.NANOSECONDS);
    }

    public void windowUsage(String client, String endpoint, double used, double limit) {
        ClientMeters clientMeters = clients.get(new ClientEndpoint(client, endpoint));
        if (clientMeters != null && limit > 0) {
            clientMeters.usage().set(Math.min(used / limit, 1.0));
        }
    }

    public void reservationStarted() { inFlight.incrementAndGet(); }

    public void reservationClosed() { inFlight.decrementAndGet(); }

    static final class HttpRequest {
        private ClientEndpoint clientEndpoint;
        private boolean limiterRejected;
    }

    private enum HttpOutcome {
        ACCEPTED, UNAUTHORIZED, CLIENT_ERROR, SERVER_ERROR, REJECTED, ABORTED;

        String tag() {
            return name().toLowerCase(Locale.ROOT);
        }

        static HttpOutcome of(HttpRequest request, int status, boolean aborted) {
            if (aborted) return ABORTED;
            if (status == 429 && request.limiterRejected) return REJECTED;
            if (status == 401 && request.clientEndpoint == null) return UNAUTHORIZED;
            if (status >= 500) return SERVER_ERROR;
            if (status >= 400) return CLIENT_ERROR;
            return ACCEPTED;
        }
    }

    private record ClientEndpoint(String client, String endpoint) {}

    private record ClientMeters(Counter incoming, Counter counted, Counter refunds,
                                Map<HttpOutcome, Counter> responses,
                                Map<RateLimitScripts.RefundResult, Counter> refundResults,
                                AtomicReference<Double> usage) {}
}
