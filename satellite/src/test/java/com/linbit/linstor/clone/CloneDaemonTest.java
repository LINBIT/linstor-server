package com.linbit.linstor.clone;

import com.linbit.linstor.logging.ErrorReporter;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Runs real (trivial) commands, as the daemon is all about following a child process.
 */
public class CloneDaemonTest
{
    private static final long TIMEOUT_SECS = 30;

    private boolean run(String... cmd) throws Exception
    {
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        CloneDaemon daemon = new CloneDaemon(
            mock(ErrorReporter.class),
            new ThreadGroup("CloneDaemonTest"),
            "clone_test",
            cmd,
            result::complete
        );
        daemon.start();
        return result.get(TIMEOUT_SECS, TimeUnit.SECONDS);
    }

    @Test
    public void successIfCommandSucceeds() throws Exception
    {
        assertThat(run("true")).isTrue();
    }

    @Test
    public void failureIfCommandFails() throws Exception
    {
        assertThat(run("sh", "-c", "echo failing >&2; exit 3")).isFalse();
    }
}
