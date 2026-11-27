package com.linbit.linstor.logging;

import com.linbit.linstor.annotation.Nullable;

import java.util.concurrent.atomic.AtomicBoolean;

import io.micrometer.context.ContextRegistry;
import io.micrometer.context.ThreadLocalAccessor;
import org.reactivestreams.Publisher;
import org.slf4j.MDC;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Hooks;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

/**
 * Keeps the per-request log id ({@link ErrorReporter#LOGID}) consistent across reactor pipelines.
 * <p>
 * The log id lives in the {@link MDC}, which is thread-local. Reactor pipelines hop threads (e.g. when a satellite
 * answer is received on a network thread), so the log id is additionally stored in the reactor subscriber
 * {@link Context} under the key {@link ErrorReporter#LOGID}. With {@link #enableReactorPropagation()} reactor restores
 * the MDC from that context whenever a signal crosses a thread boundary.
 * </p>
 */
public final class LogIdContext
{
    /**
     * Message of the assertion that every log call has to pass (see {@link StdErrorReporter}). Only checked if the
     * JVM runs with assertions enabled, i.e. in end-to-end tests (unit tests configure StdErrorReporter to disable
     * the assertions).
     */
    public static final String MISSING_MSG = "Logging without a log id. The code running on this thread has to " +
        "open a log id (LogIdContext.openNew) or inherit the one of its creator (LogIdContext.wrap, " +
        "LogIdContext.putCurrentIfAbsent, ...)";

    private static final AtomicBoolean PROPAGATION_ENABLED = new AtomicBoolean(false);

    private LogIdContext()
    {
    }

    /**
     * Restores a previous log id when closed. Does not throw checked exceptions.
     */
    public interface Scope extends AutoCloseable
    {
        @Override
        void close();
    }

    /**
     * Registers the MDC log id with the context-propagation library and enables reactor's automatic context
     * propagation. Safe to call multiple times.
     */
    public static void enableReactorPropagation()
    {
        if (PROPAGATION_ENABLED.compareAndSet(false, true))
        {
            ContextRegistry.getInstance().registerThreadLocalAccessor(new LogIdThreadLocalAccessor());
            Hooks.enableAutomaticContextPropagation();
        }
    }

    public static @Nullable String current()
    {
        return MDC.get(ErrorReporter.LOGID);
    }

    public static @Nullable String fromContext(ContextView ctx)
    {
        return ctx.getOrDefault(ErrorReporter.LOGID, null);
    }

    /**
     * Returns the given context with the given log id added, unless the context already contains a log id or the
     * given log id is <code>null</code>.
     */
    public static Context putIfAbsent(Context ctx, @Nullable String logId)
    {
        return logId == null || ctx.hasKey(ErrorReporter.LOGID) ? ctx : ctx.put(ErrorReporter.LOGID, logId);
    }

    /**
     * Returns the given context with the log id of the current thread added (see {@link #putIfAbsent}).
     */
    public static Context putCurrentIfAbsent(Context ctx)
    {
        return putIfAbsent(ctx, current());
    }

    /**
     * Sets the given log id in the MDC of the current thread (removes it if <code>null</code>). The previous value is
     * restored when the returned scope is closed.
     */
    public static Scope open(@Nullable String logId)
    {
        final @Nullable String prevLogId = current();
        set(logId);
        return () -> set(prevLogId);
    }

    /**
     * Same as {@link #open(String)} with a newly generated log id.
     */
    public static Scope openNew()
    {
        return open(ErrorReporter.getNewLogId());
    }

    /**
     * Same as {@link #openNew()}, but keeps the log id of the current thread if it has one.
     */
    public static Scope openNewIfAbsent()
    {
        final @Nullable String logId = current();
        return open(logId == null ? ErrorReporter.getNewLogId() : logId);
    }

    /**
     * Captures the log id of the current thread and returns a runnable that runs the given runnable with that log id.
     * Meant for threads that are started on behalf of the current request.
     */
    public static Runnable wrap(Runnable runnable)
    {
        final @Nullable String logId = current();
        return () ->
        {
            try (Scope ignored = open(logId))
            {
                runnable.run();
            }
        };
    }

    /**
     * Returns a flux that subscribes to the given publisher while the given log id is set in the MDC. That way
     * everything that runs synchronously during the subscription (e.g. <code>Flux.create</code> or
     * <code>Flux.defer</code> lambdas) logs with the given log id.
     */
    public static <T> Flux<T> subscribeWith(Publisher<T> publisher, @Nullable String logId)
    {
        Flux<T> ret;
        if (logId == null)
        {
            ret = Flux.from(publisher);
        }
        else
        {
            ret = Flux.from(subscriber ->
            {
                try (Scope ignored = open(logId))
                {
                    publisher.subscribe(subscriber);
                }
            });
        }
        return ret;
    }

    private static void set(@Nullable String logId)
    {
        if (logId == null)
        {
            MDC.remove(ErrorReporter.LOGID);
        }
        else
        {
            MDC.put(ErrorReporter.LOGID, logId);
        }
    }

    private static class LogIdThreadLocalAccessor implements ThreadLocalAccessor<String>
    {
        @Override
        public Object key()
        {
            return ErrorReporter.LOGID;
        }

        @Override
        public @Nullable String getValue()
        {
            return current();
        }

        @Override
        public void setValue(String value)
        {
            set(value);
        }

        /**
         * Called by reactor if the subscriber context has no log id. Keeps the log id of the current thread instead
         * of clearing it, so that signals emitted into long-lived subscriptions (e.g. event streams) are processed
         * with the log id of the emitter.
         */
        @Override
        public void setValue()
        {
            // intentionally keep the current log id
        }

        /**
         * Called when a scope ends and the thread had no log id before. Must not delegate to {@link #setValue()}.
         */
        @Override
        public void restore()
        {
            set(null);
        }
    }
}
