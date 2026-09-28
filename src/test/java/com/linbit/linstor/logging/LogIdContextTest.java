package com.linbit.linstor.logging;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiModule;
import com.linbit.linstor.api.LinStorScope;
import com.linbit.linstor.core.apicallhandler.ScopeRunner;
import com.linbit.linstor.transaction.manager.TransactionMgrGenerator;
import com.linbit.locks.LockGuard;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.MDC;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.publisher.Hooks;
import reactor.util.context.Context;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

public class LogIdContextTest
{
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private ScopeRunner scopeRunner;

    @BeforeClass
    public static void enablePropagation()
    {
        LogIdContext.enableReactorPropagation();
    }

    @AfterClass
    public static void disablePropagation()
    {
        Hooks.disableAutomaticContextPropagation();
    }

    @Before
    public void setUp()
    {
        MDC.remove(ErrorReporter.LOGID);
        scopeRunner = new ScopeRunner(
            mock(ErrorReporter.class),
            mock(TransactionMgrGenerator.class),
            new LinStorScope()
        );
    }

    @After
    public void tearDown()
    {
        MDC.remove(ErrorReporter.LOGID);
    }

    @Test
    public void openRestoresPreviousLogId()
    {
        try (LogIdContext.Scope outer = LogIdContext.open("aaaaaa"))
        {
            try (LogIdContext.Scope inner = LogIdContext.open("bbbbbb"))
            {
                assertThat(LogIdContext.current()).isEqualTo("bbbbbb");
            }
            assertThat(LogIdContext.current()).isEqualTo("aaaaaa");
        }
        assertThat(LogIdContext.current()).isNull();
    }

    @Test
    public void emissionFromForeignThreadRestoresLogIdOfSubscriber() throws Exception
    {
        AtomicReference<FluxSink<String>> sinkRef = new AtomicReference<>();
        AtomicReference<@Nullable String> seenLogId = new AtomicReference<>();
        Flux.<String>create(sinkRef::set)
            .map(ignored -> String.valueOf(MDC.get(ErrorReporter.LOGID)))
            .contextWrite(Context.of(ErrorReporter.LOGID, "c0ffee"))
            .subscribe(seenLogId::set);

        AtomicReference<@Nullable String> logIdAfterEmit = new AtomicReference<>();
        Thread emitter = new Thread(() ->
        {
            MDC.put(ErrorReporter.LOGID, "0e0e0e");
            sinkRef.get().next("answer");
            logIdAfterEmit.set(MDC.get(ErrorReporter.LOGID));
        });
        emitter.start();
        emitter.join();

        assertThat(seenLogId.get()).isEqualTo("c0ffee");
        // the emitting thread gets its own log id back
        assertThat(logIdAfterEmit.get()).isEqualTo("0e0e0e");
    }

    @Test
    public void emissionWithoutContextLogIdKeepsLogIdOfEmitter() throws Exception
    {
        // e.g. an event stream that was subscribed to at startup, emitted to by a device manager cycle
        AtomicReference<FluxSink<String>> sinkRef = new AtomicReference<>();
        AtomicReference<@Nullable String> seenLogId = new AtomicReference<>();
        Flux.<String>create(sinkRef::set)
            .map(ignored -> String.valueOf(MDC.get(ErrorReporter.LOGID)))
            .subscribe(seenLogId::set);

        AtomicReference<@Nullable String> logIdAfterEmit = new AtomicReference<>();
        Thread emitter = new Thread(() ->
        {
            MDC.put(ErrorReporter.LOGID, "0e0e0e");
            sinkRef.get().next("event");
            logIdAfterEmit.set(MDC.get(ErrorReporter.LOGID));
        });
        emitter.start();
        emitter.join();

        assertThat(seenLogId.get()).isEqualTo("0e0e0e");
        assertThat(logIdAfterEmit.get()).isEqualTo("0e0e0e");
    }

    @Test
    public void emissionWithContextLogIdDoesNotLeakIntoEmitter() throws Exception
    {
        AtomicReference<FluxSink<String>> sinkRef = new AtomicReference<>();
        AtomicReference<@Nullable String> seenLogId = new AtomicReference<>();
        Flux.<String>create(sinkRef::set)
            .map(ignored -> String.valueOf(MDC.get(ErrorReporter.LOGID)))
            .contextWrite(Context.of(ErrorReporter.LOGID, "c0ffee"))
            .subscribe(seenLogId::set);

        AtomicReference<@Nullable String> logIdAfterEmit = new AtomicReference<>();
        Thread emitter = new Thread(() ->
        {
            // the emitting thread has no log id
            sinkRef.get().next("answer");
            logIdAfterEmit.set(MDC.get(ErrorReporter.LOGID));
        });
        emitter.start();
        emitter.join();

        assertThat(seenLogId.get()).isEqualTo("c0ffee");
        assertThat(logIdAfterEmit.get()).isNull();
    }

    @Test
    public void scopeUsesLogIdOfSubscriberContext()
    {
        MDC.put(ErrorReporter.LOGID, "a55e3b");
        Flux<String> flux = scope(() -> Flux.just(String.valueOf(MDC.get(ErrorReporter.LOGID))));
        MDC.put(ErrorReporter.LOGID, "caller");

        List<String> result = flux
            .contextWrite(apiCallContext().put(ErrorReporter.LOGID, "5c0be1"))
            .collectList()
            .block(TIMEOUT);

        assertThat(result).containsExactly("5c0be1");
        assertThat(MDC.get(ErrorReporter.LOGID)).isEqualTo("caller");
    }

    @Test
    public void scopeFallsBackToAssemblyLogIdForAsyncContinuations() throws Exception
    {
        AtomicReference<FluxSink<String>> sinkRef = new AtomicReference<>();
        List<String> seenLogIds = new ArrayList<>();

        MDC.put(ErrorReporter.LOGID, "a55e3b");
        Flux<String> flux = scope(
            () -> Flux.concat(
                // runs during the subscription of the inner flux, i.e. after the callable returned
                Flux.defer(() -> Flux.just(String.valueOf(MDC.get(ErrorReporter.LOGID)))),
                // emitted later from another thread, like a satellite answer
                Flux.<String>create(sinkRef::set).map(ignored -> String.valueOf(MDC.get(ErrorReporter.LOGID)))
            )
        );
        MDC.remove(ErrorReporter.LOGID);

        flux.contextWrite(apiCallContext()).subscribe(seenLogIds::add);
        assertThat(MDC.get(ErrorReporter.LOGID)).isNull();

        Thread emitter = new Thread(() ->
        {
            sinkRef.get().next("answer");
            sinkRef.get().complete();
        });
        emitter.start();
        emitter.join();

        assertThat(seenLogIds).containsExactly("a55e3b", "a55e3b");
    }

    @Test
    public void scopeRestoresLogIdOnException()
    {
        Flux<String> flux = scope(() ->
        {
            throw new IllegalStateException("expected");
        });

        MDC.put(ErrorReporter.LOGID, "caller");
        assertThatThrownBy(
            () -> flux.contextWrite(apiCallContext().put(ErrorReporter.LOGID, "5c0be1")).blockLast(TIMEOUT)
        ).hasMessageContaining("expected");
        assertThat(MDC.get(ErrorReporter.LOGID)).isEqualTo("caller");
    }

    private Flux<String> scope(Callable<Flux<String>> callable)
    {
        return scopeRunner.fluxInTransactionlessScope("test", LockGuard.createDeferred(), callable);
    }

    private static Context apiCallContext()
    {
        return Context.of(ApiModule.API_CALL_NAME, "test");
    }
}
