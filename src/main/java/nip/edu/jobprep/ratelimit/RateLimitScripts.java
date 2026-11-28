package nip.edu.jobprep.ratelimit;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.data.redis.connection.jedis.JedisConnectionFactory;
import lombok.extern.slf4j.Slf4j;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.List;

@Slf4j
public final class RateLimitScripts implements DisposableBean {

    private static final DefaultRedisScript<List> RESERVE_SCRIPT = script("redis/rate_limit_reserve.lua");

    private static final DefaultRedisScript<Long> REFUND_LONG_SCRIPT = longScript("redis/rate_limit_refund.lua");

    private static DefaultRedisScript<List> script(String location) {
        DefaultRedisScript<List> s = new DefaultRedisScript<>();
        s.setLocation(new ClassPathResource(location));
        s.setResultType(List.class);
        return s;
    }

    private static DefaultRedisScript<Long> longScript(String location) {
        DefaultRedisScript<Long> s = new DefaultRedisScript<>();
        s.setLocation(new ClassPathResource(location));
        s.setResultType(Long.class);
        return s;
    }

    private final StringRedisTemplate redis;

    private final RateLimitMetrics metrics;

    public RateLimitScripts(RedisConnectionFactory rateLimitConnectionFactory, RateLimitMetrics metrics) {
        this.redis = new StringRedisTemplate(rateLimitConnectionFactory);
        this.metrics = metrics;
    }

    @SuppressWarnings("unchecked")
    public ReserveResult reserve(List<String> keys, long nowMs, long windowMs, double limit) {
        long start = System.nanoTime();
        boolean failed = false;
        try {
            List<String> out = (List<String>) redis.execute(RESERVE_SCRIPT, keys,
                    String.valueOf(nowMs), String.valueOf(windowMs), String.valueOf(limit));
            return new ReserveResult(
                    "1".equals(out.get(0)),
                    Long.parseLong(out.get(1)),
                    Long.parseLong(out.get(2)) / 100.0);
        } catch (RuntimeException e) {
            failed = true;
            metrics.redisErrorReserve();
            throw e;
        } finally {
            metrics.evalReserve(failed, System.nanoTime() - start);
        }
    }

    public RefundResult refund(String key) {
        long start = System.nanoTime();
        boolean failed = true;
        try {
            Long result = redis.execute(REFUND_LONG_SCRIPT, List.of(key));
            if (Long.valueOf(1L).equals(result)) {
                failed = false;
                return RefundResult.RETURNED;
            }
            if (Long.valueOf(0L).equals(result)) {
                failed = false;
                return RefundResult.NO_SLOT;
            }
            log.warn("rate limit refund returned an unexpected result");
            return RefundResult.UNCONFIRMED;
        } catch (RuntimeException e) {
            log.warn("rate limit refund unconfirmed: {}: {}",
                    e.getClass().getSimpleName(), e.getMessage());
            return RefundResult.UNCONFIRMED;
        } finally {
            if (failed) {
                metrics.redisErrorRefund();
            }
            metrics.evalRefund(failed, System.nanoTime() - start);
        }
    }

    public enum RefundResult {
        RETURNED, NO_SLOT, UNCONFIRMED
    }

    public record ReserveResult(boolean allowed, long retryAfterMs, double used) {
    }

    @Override
    public void destroy() {
        if (redis.getConnectionFactory() instanceof JedisConnectionFactory jf) {
            jf.destroy();
        }
    }
}
