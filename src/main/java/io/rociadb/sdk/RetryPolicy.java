package io.rociadb.sdk;

import io.grpc.Status;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;

/**
 * How {@link RociaDbClient#retry} replays a call: exponential backoff with full jitter.
 *
 * <p>Attempt <i>n</i> (zero-based) is followed by a wait drawn uniformly from
 * {@code [0, min(baseDelay * 2^n, maxDelay)]}. {@code ABORTED} is always retried;
 * {@code UNAVAILABLE} only with {@link #withRetryUnavailable(boolean)}; nothing else ever is.
 *
 * <table>
 *   <caption>Defaults</caption>
 *   <tr><th>Field</th><th>Default</th></tr>
 *   <tr><td>{@code maxAttempts}</td><td>3 — {@code 1} disables retrying, {@code 0} is read as {@code 1}</td></tr>
 *   <tr><td>{@code baseDelay}</td><td>100 ms — {@code Duration.ZERO} retries without sleeping</td></tr>
 *   <tr><td>{@code maxDelay}</td><td>2 s — applied last, so a value below {@code baseDelay} wins</td></tr>
 *   <tr><td>{@code retryUnavailable}</td><td>{@code false}</td></tr>
 * </table>
 *
 * <p>Instances are immutable; every {@code with*} method returns a new one.
 */
public final class RetryPolicy {
    static final int DEFAULT_MAX_ATTEMPTS = 3;
    static final Duration DEFAULT_BASE_DELAY = Duration.ofMillis(100);
    static final Duration DEFAULT_MAX_DELAY = Duration.ofSeconds(2);
    private static final RetryPolicy DEFAULTS =
            new RetryPolicy(DEFAULT_MAX_ATTEMPTS, DEFAULT_BASE_DELAY, DEFAULT_MAX_DELAY, false);

    private final int maxAttempts;
    private final Duration baseDelay;
    private final Duration maxDelay;
    private final boolean retryUnavailable;

    private RetryPolicy(int maxAttempts, Duration baseDelay, Duration maxDelay, boolean retryUnavailable) {
        this.maxAttempts = maxAttempts;
        this.baseDelay = baseDelay;
        this.maxDelay = maxDelay;
        this.retryUnavailable = retryUnavailable;
    }

    /**
     * The default policy.
     *
     * @return the defaults
     */
    public static RetryPolicy defaults() {
        return DEFAULTS;
    }

    /**
     * Sets how many attempts are made in total, the first included.
     *
     * @param maxAttempts the attempt count; {@code 0} or less is read as {@code 1}
     * @return a copy carrying it
     */
    public RetryPolicy withMaxAttempts(int maxAttempts) {
        return new RetryPolicy(maxAttempts, baseDelay, maxDelay, retryUnavailable);
    }

    /**
     * Sets the ceiling of the first wait, doubled after each attempt.
     *
     * @param baseDelay the base delay; negative is read as zero
     * @return a copy carrying it
     */
    public RetryPolicy withBaseDelay(Duration baseDelay) {
        return new RetryPolicy(maxAttempts, Objects.requireNonNull(baseDelay, "baseDelay"), maxDelay, retryUnavailable);
    }

    /**
     * Caps every wait's ceiling.
     *
     * @param maxDelay the cap; negative is read as zero
     * @return a copy carrying it
     */
    public RetryPolicy withMaxDelay(Duration maxDelay) {
        return new RetryPolicy(maxAttempts, baseDelay, Objects.requireNonNull(maxDelay, "maxDelay"), retryUnavailable);
    }

    /**
     * Also retries {@code UNAVAILABLE}. Safe for a read, and for a write that carries a
     * caller-supplied idempotency key; off by default because a write with an SDK-generated key
     * replayed this way is a second, distinct write, and the first may well have landed. Give
     * this policy a {@code maxDelay} measured in seconds.
     *
     * @param retryUnavailable whether to retry {@code UNAVAILABLE}
     * @return a copy carrying it
     */
    public RetryPolicy withRetryUnavailable(boolean retryUnavailable) {
        return new RetryPolicy(maxAttempts, baseDelay, maxDelay, retryUnavailable);
    }

    /** @return the attempt count, as configured */
    public int maxAttempts() {
        return maxAttempts;
    }

    /** @return the base delay */
    public Duration baseDelay() {
        return baseDelay;
    }

    /** @return the delay cap */
    public Duration maxDelay() {
        return maxDelay;
    }

    /** @return whether {@code UNAVAILABLE} is retried */
    public boolean retryUnavailable() {
        return retryUnavailable;
    }

    int effectiveMaxAttempts() {
        return Math.max(1, maxAttempts);
    }

    boolean isRetryable(RociaDbException error) {
        if (error.isAborted()) {
            return true;
        }
        return retryUnavailable && error.code().filter(code -> code == Status.Code.UNAVAILABLE).isPresent();
    }

    /** The full-jitter wait after the zero-based attempt {@code attempt}. */
    Duration delayAfter(int attempt) {
        long base = Math.max(0, baseDelay.toNanos());
        long max = Math.max(0, maxDelay.toNanos());
        long ceiling = base;
        for (int i = 0; i < attempt && ceiling < max; i++) {
            ceiling = ceiling > Long.MAX_VALUE / 2 ? Long.MAX_VALUE : ceiling * 2;
        }
        ceiling = Math.min(ceiling, max);
        if (ceiling <= 0) {
            return Duration.ZERO;
        }
        return Duration.ofNanos(ThreadLocalRandom.current().nextLong(ceiling + 1 > 0 ? ceiling + 1 : ceiling));
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof RetryPolicy that
                && maxAttempts == that.maxAttempts
                && retryUnavailable == that.retryUnavailable
                && baseDelay.equals(that.baseDelay)
                && maxDelay.equals(that.maxDelay);
    }

    @Override
    public int hashCode() {
        return Objects.hash(maxAttempts, baseDelay, maxDelay, retryUnavailable);
    }

    @Override
    public String toString() {
        return "RetryPolicy[maxAttempts=" + maxAttempts + ", baseDelay=" + baseDelay + ", maxDelay=" + maxDelay
                + ", retryUnavailable=" + retryUnavailable + "]";
    }
}
