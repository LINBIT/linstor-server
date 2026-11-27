package com.linbit.linstor.api;

import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlConfApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRemoteApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.FreeCapacityFetcher;
import com.linbit.linstor.core.identifier.RemoteName;
import com.linbit.linstor.core.objects.remotes.AbsRemote;
import com.linbit.linstor.core.objects.remotes.S3Remote;

import jakarta.inject.Inject;
import jakarta.inject.Provider;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.google.inject.testing.fieldbinder.Bind;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Creates S3 remotes with IPv6 endpoints.
 * <p>
 * Unlike {@link RemoteApiTest}, {@link BackupToS3} is <b>not</b> mocked here. The connection check of
 * "remote create s3" therefore goes through the real AWS SDK client, which has to parse the IPv6 endpoint, connect to
 * it and build the request (path, Host header, signature) for it. The S3 side is a minimal fake that is bound to the
 * IPv6 loopback address only, so a request that is not really sent via IPv6 cannot be answered.
 * </p>
 */
public class RemoteS3Ipv6ApiTest extends ApiTestBase
{
    private static final String TEST_REMOTE_NAME = "testRemote";
    private static final String TEST_BUCKET = "testbucket";
    private static final String TEST_REGION = "us-east-1";
    private static final String MASTER_PASSPHRASE = "topSecret";

    private static final String IPV6_LOOPBACK = "::1";
    private static final String IPV6_LOOPBACK_UNCOMPRESSED = "0:0:0:0:0:0:0:1";

    private static final long RC_REMOTE_CREATED =
        ApiConsts.MASK_REMOTE | ApiConsts.MASK_MOD | ApiConsts.CREATED;
    private static final long RC_REMOTE_UNREACHABLE =
        ApiConsts.MASK_BACKUP | ApiConsts.MASK_MOD | ApiConsts.FAIL_UNKNOWN_ERROR;
    private static final long RC_REMOTE_INVALID_ENDPOINT =
        ApiConsts.MASK_REMOTE | ApiConsts.MASK_MOD | ApiConsts.FAIL_UNKNOWN_ERROR;

    private static final String S3_XML_NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/";
    private static final String S3_LIST_RESPONSE = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>" +
        "<ListBucketResult xmlns=\"" + S3_XML_NAMESPACE + "\">" +
        "<Name>" + TEST_BUCKET + "</Name><Prefix></Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys>" +
        "<IsTruncated>false</IsTruncated></ListBucketResult>";
    private static final String S3_REQUEST_PAYMENT_RESPONSE = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>" +
        "<RequestPaymentConfiguration xmlns=\"" + S3_XML_NAMESPACE + "\">" +
        "<Payer>BucketOwner</Payer></RequestPaymentConfiguration>";
    private static final int HTTP_OK = 200;

    @Inject
    private Provider<CtrlRemoteApiCallHandler> remoteApiCallHandlerProvider;

    @Inject
    private Provider<CtrlConfApiCallHandler> ctrlConfApiCallHandlerProvider;

    @Bind
    @Mock
    protected FreeCapacityFetcher freeCapacityFetcher;

    private HttpServer fakeS3;
    private int fakeS3Port;
    private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();
        leaveScope();

        InetAddress ipv6Loopback = InetAddress.getByName(IPV6_LOOPBACK);
        assertThat(ipv6Loopback).isInstanceOf(Inet6Address.class);
        try
        {
            // only bound to ::1, NOT to 127.0.0.1
            fakeS3 = HttpServer.create(new InetSocketAddress(ipv6Loopback, 0), 0);
        }
        catch (IOException exc)
        {
            Assume.assumeNoException("IPv6 loopback address is not available on this machine", exc);
        }
        fakeS3.createContext("/", this::handleS3Request);
        fakeS3.start();
        fakeS3Port = fakeS3.getAddress().getPort();

        setMasterPassphrase();
    }

    @After
    @Override
    public void tearDown() throws Exception
    {
        if (fakeS3 != null)
        {
            fakeS3.stop(0);
        }
        super.tearDown();
    }

    @Test
    public void createS3RemoteIpv6PathStyle() throws Exception
    {
        String endpoint = "http://[" + IPV6_LOOPBACK + "]:" + fakeS3Port;

        ApiCallRc rc = createS3(endpoint, true);
        assertThat(rc).hasSize(1);
        expectRc(0, RC_REMOTE_CREATED, rc.get(0));

        S3Remote remote = getS3Remote();
        // the endpoint is stored as given, including the brackets
        assertThat(remote.getUrl()).isEqualTo(endpoint);
        assertThat(remote.getFlags().isSet(AbsRemote.Flags.S3_USE_PATH_STYLE)).isTrue();
        assertThat(remoteApiCallHandlerProvider.get().listS3()).hasSize(1);
        assertThat(remoteApiCallHandlerProvider.get().listS3().get(0).getEndpoint()).isEqualTo(endpoint);

        assertBucketListedViaPathStyle("[" + IPV6_LOOPBACK + "]:" + fakeS3Port);
    }

    @Test
    public void createS3RemoteIpv6UncompressedAddress() throws Exception
    {
        String endpoint = "http://[" + IPV6_LOOPBACK_UNCOMPRESSED + "]:" + fakeS3Port;

        ApiCallRc rc = createS3(endpoint, true);
        assertThat(rc).hasSize(1);
        expectRc(0, RC_REMOTE_CREATED, rc.get(0));

        assertThat(getS3Remote().getUrl()).isEqualTo(endpoint);
        assertBucketListedViaPathStyle("[" + IPV6_LOOPBACK_UNCOMPRESSED + "]:" + fakeS3Port);
    }

    @Test
    public void createS3RemoteIpv6TrailingSlash() throws Exception
    {
        String endpoint = "http://[" + IPV6_LOOPBACK + "]:" + fakeS3Port + "/";

        ApiCallRc rc = createS3(endpoint, true);
        assertThat(rc).hasSize(1);
        expectRc(0, RC_REMOTE_CREATED, rc.get(0));

        assertBucketListedViaPathStyle("[" + IPV6_LOOPBACK + "]:" + fakeS3Port);
    }

    /**
     * An IPv6 address needs its brackets as soon as a port is given. Without them the last group of the address and the
     * port are ambiguous. Such an endpoint must be rejected instead of creating a remote that can never be reached.
     */
    @Test
    public void createS3RemoteIpv6WithoutBracketsFails() throws Exception
    {
        ApiCallRc rc = createS3("http://" + IPV6_LOOPBACK + ":" + fakeS3Port, true);
        assertThat(rc).hasSize(1);
        expectRc(0, RC_REMOTE_INVALID_ENDPOINT, rc.get(0));

        assertThat(remoteMap.get(new RemoteName(TEST_REMOTE_NAME))).isNull();
        assertThat(requests).isEmpty();
    }

    @Test
    public void createS3RemoteIpv6UnreachableFails() throws Exception
    {
        // nobody is listening there anymore
        fakeS3.stop(0);

        ApiCallRc rc = createS3("http://[" + IPV6_LOOPBACK + "]:" + fakeS3Port, true);
        assertThat(rc).hasSize(1);
        expectRc(0, RC_REMOTE_UNREACHABLE, rc.get(0));

        assertThat(remoteMap.get(new RemoteName(TEST_REMOTE_NAME))).isNull();
    }

    @Test
    public void modifyS3RemoteToIpv6Endpoint() throws Exception
    {
        String ipv6Endpoint = "http://[" + IPV6_LOOPBACK + "]:" + fakeS3Port;
        String otherIpv6Endpoint = "http://[" + IPV6_LOOPBACK_UNCOMPRESSED + "]:" + fakeS3Port;

        ApiCallRc rc = createS3(ipv6Endpoint, true);
        assertThat(rc).hasSize(1);
        expectRc(0, RC_REMOTE_CREATED, rc.get(0));
        requests.clear();

        // a successful S3 remote modification currently only responds with satellite update answers
        rc = collect(
            remoteApiCallHandlerProvider.get()
                .changeS3(TEST_REMOTE_NAME, otherIpv6Endpoint, null, null, null, null)
        );
        assertThat(rc).isEmpty();

        assertThat(getS3Remote().getUrl()).isEqualTo(otherIpv6Endpoint);
        assertBucketListedViaPathStyle("[" + IPV6_LOOPBACK_UNCOMPRESSED + "]:" + fakeS3Port);
    }

    private ApiCallRc createS3(String endpointRef, boolean usePathStyleRef) throws Exception
    {
        return collect(
            remoteApiCallHandlerProvider.get().createS3(
                TEST_REMOTE_NAME,
                endpointRef,
                TEST_BUCKET,
                TEST_REGION,
                "accessKey",
                "secretKey",
                usePathStyleRef
            )
        );
    }

    /**
     * Asserts that the connection check ("list objects") arrived at the fake S3 with path-style addressing and with
     * the expected Host header.
     */
    private void assertBucketListedViaPathStyle(String expectedHostHeaderRef)
    {
        assertThat(requests).isNotEmpty();
        assertThat(requests)
            .as("requests received by the fake S3: %s", requests)
            .anySatisfy(
                req ->
                {
                    assertThat(req.method).isEqualTo("GET");
                    assertThat(req.uri.getPath()).isIn("/" + TEST_BUCKET, "/" + TEST_BUCKET + "/");
                    assertThat(req.uri.getQuery()).contains("list-type=2");
                }
            );
        assertThat(requests).allSatisfy(
            req ->
            {
                assertThat(req.hostHeader).isEqualTo(expectedHostHeaderRef);
                assertThat(req.remoteAddress).isInstanceOf(Inet6Address.class);
                assertThat(req.authorizationHeader).isNotEmpty();
            }
        );
    }

    private void handleS3Request(HttpExchange exchangeRef) throws IOException
    {
        URI uri = exchangeRef.getRequestURI();
        requests.add(
            new RecordedRequest(
                exchangeRef.getRequestMethod(),
                uri,
                exchangeRef.getRequestHeaders().getFirst("Host"),
                exchangeRef.getRequestHeaders().getFirst("Authorization"),
                exchangeRef.getRemoteAddress().getAddress()
            )
        );

        String query = uri.getQuery();
        String response = query != null && query.contains("requestPayment") ?
            S3_REQUEST_PAYMENT_RESPONSE :
            S3_LIST_RESPONSE;
        byte[] responseBytes = response.getBytes(StandardCharsets.UTF_8);

        exchangeRef.getResponseHeaders().add("Content-Type", "application/xml");
        exchangeRef.sendResponseHeaders(HTTP_OK, responseBytes.length);
        try (OutputStream out = exchangeRef.getResponseBody())
        {
            out.write(responseBytes);
        }
    }

    private void setMasterPassphrase() throws Exception
    {
        ApiCallRc rc = collect(ctrlConfApiCallHandlerProvider.get().setPassphrase(MASTER_PASSPHRASE, null));
        assertThat(rc).hasSize(1);
        expectRc(0, ApiConsts.MASK_CTRL_CONF | ApiConsts.MASK_CRT | ApiConsts.CREATED, rc.get(0));
    }

    private S3Remote getS3Remote() throws Exception
    {
        AbsRemote remote = remoteMap.get(new RemoteName(TEST_REMOTE_NAME));
        assertThat(remote).isInstanceOf(S3Remote.class);
        return (S3Remote) remote;
    }

    private static class RecordedRequest
    {
        private final String method;
        private final URI uri;
        private final String hostHeader;
        private final String authorizationHeader;
        private final InetAddress remoteAddress;

        RecordedRequest(
            String methodRef,
            URI uriRef,
            String hostHeaderRef,
            String authorizationHeaderRef,
            InetAddress remoteAddressRef
        )
        {
            method = methodRef;
            uri = uriRef;
            hostHeader = hostHeaderRef;
            authorizationHeader = authorizationHeaderRef;
            remoteAddress = remoteAddressRef;
        }

        @Override
        public String toString()
        {
            return method + " " + uri + " (Host: " + hostHeader + ")";
        }
    }
}
