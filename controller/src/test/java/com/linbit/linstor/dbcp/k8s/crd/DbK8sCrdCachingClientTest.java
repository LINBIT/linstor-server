package com.linbit.linstor.dbcp.k8s.crd;

import com.linbit.linstor.core.cfg.CtrlConfig;
import com.linbit.linstor.dbdrivers.k8s.K8sResourceClient;
import com.linbit.linstor.dbdrivers.k8s.crd.GenCrdCurrent;
import com.linbit.linstor.dbdrivers.k8s.crd.LinstorCrd;
import com.linbit.linstor.dbdrivers.k8s.crd.LinstorSpec;
import com.linbit.linstor.logging.ErrorReporter;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.fabric8.kubernetes.api.model.HasMetadata;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Several controller threads (SpaceTrackingService, the scheduled DB export, ...) can ask for the caching client of
 * a CRD type for the first time at the same moment during startup. Building a {@code K8sCachingClient} lists the
 * resources from the API server, so the mapping function of {@code computeIfAbsent} runs for the duration of a
 * request, and the cache must tolerate another type being added meanwhile.
 *
 * The test points a real Kubernetes client at a local HTTP server that holds back the list of one CRD type until
 * the caching client of another type has been created.
 */
public class DbK8sCrdCachingClientTest
{
    private static final Class<? extends LinstorCrd<? extends LinstorSpec<?, ?>>> SLOW_TYPE =
        GenCrdCurrent.AuthTokens.class;
    private static final Class<? extends LinstorCrd<? extends LinstorSpec<?, ?>>> OTHER_TYPE =
        GenCrdCurrent.Files.class;
    private static final long WAIT_SEC = 10;
    /** How long the other thread may stay blocked behind the slow one (a thread-safe map may serialize them). */
    private static final long OTHER_TYPE_GRACE_SEC = 2;
    private static final String[] CLIENT_PROPERTIES = {
        "kubernetes.master",
        "kubernetes.auth.tryKubeConfig",
        "kubernetes.auth.tryServiceAccount",
        "kubernetes.namespace",
    };

    private final CountDownLatch slowListEntered = new CountDownLatch(1);
    private final CountDownLatch otherTypeDone = new CountDownLatch(1);
    private final Map<String, AtomicInteger> listRequests = new ConcurrentHashMap<>();
    private final Map<String, String> savedProperties = new HashMap<>();

    private HttpServer apiServer;
    private ExecutorService apiServerExecutor;
    private ExecutorService executor;
    private DbK8sCrd dbK8sCrd;

    @Before
    public void setUp() throws Exception
    {
        apiServer = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        apiServer.createContext("/", this::serveList);
        apiServerExecutor = Executors.newCachedThreadPool();
        apiServer.setExecutor(apiServerExecutor);
        apiServer.start();

        for (String prop : CLIENT_PROPERTIES)
        {
            savedProperties.put(prop, System.getProperty(prop));
        }
        System.setProperty("kubernetes.master", "http://127.0.0.1:" + apiServer.getAddress().getPort());
        System.setProperty("kubernetes.auth.tryKubeConfig", "false");
        System.setProperty("kubernetes.auth.tryServiceAccount", "false");
        System.setProperty("kubernetes.namespace", "default");

        CtrlConfig ctrlCfg = mock(CtrlConfig.class);
        when(ctrlCfg.getDbConnectionUrl()).thenReturn("k8s");
        dbK8sCrd = new DbK8sCrd(mock(ErrorReporter.class), ctrlCfg, null, null);
        dbK8sCrd.start();

        executor = Executors.newFixedThreadPool(2);
    }

    @After
    public void tearDown()
    {
        otherTypeDone.countDown();
        if (executor != null)
        {
            executor.shutdownNow();
        }
        if (dbK8sCrd != null && dbK8sCrd.getClient() != null)
        {
            dbK8sCrd.getClient().close();
        }
        if (apiServer != null)
        {
            apiServer.stop(0);
        }
        if (apiServerExecutor != null)
        {
            apiServerExecutor.shutdownNow();
        }
        for (Map.Entry<String, String> saved : savedProperties.entrySet())
        {
            if (saved.getValue() == null)
            {
                System.clearProperty(saved.getKey());
            }
            else
            {
                System.setProperty(saved.getKey(), saved.getValue());
            }
        }
    }

    @Test(timeout = 60_000)
    public void cachingClientToleratesAnotherTypeAddedWhileListing() throws Exception
    {
        Future<K8sResourceClient<?>> slow = executor.submit(() -> dbK8sCrd.getCachingClient(SLOW_TYPE));
        assertThat(slowListEntered.await(WAIT_SEC, TimeUnit.SECONDS)).isTrue();

        // while the slow type is still listing, a second thread adds another type to the cache
        Future<K8sResourceClient<?>> other = executor.submit(() -> dbK8sCrd.getCachingClient(OTHER_TYPE));
        try
        {
            other.get(OTHER_TYPE_GRACE_SEC, TimeUnit.SECONDS);
        }
        catch (TimeoutException blockedBehindSlowType)
        {
            // allowed: it completes once the slow type is cached
        }
        otherTypeDone.countDown();

        // with a plain HashMap, this throws an ExecutionException caused by a ConcurrentModificationException
        K8sResourceClient<?> slowClient = slow.get(WAIT_SEC, TimeUnit.SECONDS);
        K8sResourceClient<?> otherClient = other.get(WAIT_SEC, TimeUnit.SECONDS);

        assertThat(slowClient).isNotNull();
        assertThat(otherClient).isNotNull().isNotSameAs(slowClient);
        assertThat(dbK8sCrd.getCachingClient(SLOW_TYPE)).isSameAs(slowClient);
        assertThat(dbK8sCrd.getCachingClient(OTHER_TYPE)).isSameAs(otherClient);
        assertThat(listRequests.get(HasMetadata.getPlural(SLOW_TYPE))).hasValue(1);
        assertThat(listRequests.get(HasMetadata.getPlural(OTHER_TYPE))).hasValue(1);
    }

    private void serveList(HttpExchange exchange) throws IOException
    {
        String path = exchange.getRequestURI().getPath();
        String plural = path.substring(path.lastIndexOf('/') + 1);
        listRequests.computeIfAbsent(plural, ignored -> new AtomicInteger()).incrementAndGet();
        if (plural.equals(HasMetadata.getPlural(SLOW_TYPE)))
        {
            slowListEntered.countDown();
            try
            {
                otherTypeDone.await(WAIT_SEC, TimeUnit.SECONDS);
            }
            catch (InterruptedException interrupted)
            {
                Thread.currentThread().interrupt();
            }
        }
        byte[] body = "{\"apiVersion\":\"v1\",\"kind\":\"List\",\"metadata\":{\"resourceVersion\":\"1\"},\"items\":[]}"
            .getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream out = exchange.getResponseBody())
        {
            out.write(body);
        }
    }
}
