package com.linbit.linstor.logging;

import com.linbit.linstor.annotation.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.MDC;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the assertion that every log call of a {@link StdErrorReporter} needs a log id, and the switch that
 * {@link StdErrorReporterTestBuilder} uses to disable it for unit tests.
 */
public class StdErrorReporterLogIdAssertionTest
{
    private static final Path TEST_LOG_DIR = Paths.get("build/test-logs/logIdAssertion");
    private static final String TEST_MSG = "test message";

    private @Nullable StdErrorReporter errReporter;

    @Before
    public void setUp() throws IOException
    {
        // the assertion can only fail if the JVM runs with assertions enabled (gradle does that by default)
        Assume.assumeTrue("assertions are disabled", StdErrorReporter.class.desiredAssertionStatus());

        deleteDirectory(TEST_LOG_DIR);
        MDC.remove(ErrorReporter.LOGID);
    }

    @After
    public void tearDown() throws Exception
    {
        MDC.remove(ErrorReporter.LOGID);
        if (errReporter != null)
        {
            errReporter.shutdown();
        }
    }

    @Test
    public void builderDefaultAllowsLoggingWithoutLogId() throws Exception
    {
        errReporter = newBuilder().build();

        assertThatCode(this::logOnAllLevels).doesNotThrowAnyException();
        assertThat(listErrorReportFiles()).isEmpty();
    }

    @Test
    public void enabledAssertionRejectsLoggingWithoutLogId() throws Exception
    {
        errReporter = buildWithEnabledAssertion();
        final StdErrorReporter reporter = errReporter;
        assertThat(listErrorReportFiles()).isEmpty();

        assertFailsWithMissingLogId(() -> reporter.logTrace(TEST_MSG));
        assertFailsWithMissingLogId(() -> reporter.logDebug(TEST_MSG));
        assertFailsWithMissingLogId(() -> reporter.logInfo(TEST_MSG));
        assertFailsWithMissingLogId(() -> reporter.logWarning(TEST_MSG));
        assertFailsWithMissingLogId(() -> reporter.logError(TEST_MSG));

        // the AssertionError might kill a thread without anybody noticing, so every miss also has an error report
        final int logLevelCount = 5;
        assertThat(listErrorReportFiles()).hasSize(logLevelCount);
        assertThat(Files.readString(listErrorReportFiles().get(0))).contains(LogIdContext.MISSING_MSG);
    }

    @Test
    public void enabledAssertionAllowsLoggingWithLogId() throws Exception
    {
        errReporter = buildWithEnabledAssertion();

        try (LogIdContext.Scope ignored = LogIdContext.openNew())
        {
            assertThatCode(this::logOnAllLevels).doesNotThrowAnyException();
        }
        assertThat(listErrorReportFiles()).isEmpty();
    }

    /**
     * The constructor itself logs, also through the {@link H2ErrorReporter} that it is about to create. Without a
     * log id that has to end in the assertion's message, not in a NullPointerException caused by the not yet
     * existing H2ErrorReporter.
     */
    @Test
    public void enabledAssertionRejectsConstructionWithoutLogId()
    {
        assertFailsWithMissingLogId(() -> newBuilder().withEnableHasLogIdAssertions(true).build());
    }

    private static void assertFailsWithMissingLogId(Runnable runnableRef)
    {
        assertThatThrownBy(runnableRef::run)
            .isInstanceOf(AssertionError.class)
            .hasMessage(LogIdContext.MISSING_MSG);
    }

    private void logOnAllLevels()
    {
        final StdErrorReporter reporter = errReporter;
        assertThat(reporter).isNotNull();
        reporter.logTrace(TEST_MSG);
        reporter.logDebug(TEST_MSG);
        reporter.logInfo(TEST_MSG);
        reporter.logWarning(TEST_MSG);
        reporter.logError(TEST_MSG);
    }

    /**
     * The constructor already logs, so a reporter with enabled assertion can only be built with a log id.
     */
    private StdErrorReporter buildWithEnabledAssertion()
    {
        try (LogIdContext.Scope ignored = LogIdContext.openNew())
        {
            return newBuilder().withEnableHasLogIdAssertions(true).build();
        }
    }

    private StdErrorReporterTestBuilder newBuilder()
    {
        return new StdErrorReporterTestBuilder()
            .withLogDirectory(TEST_LOG_DIR)
            .withPrintStackTraces(false)
            // do not change the global log levels for other tests
            .withLogLevel(null)
            .withLinstorLogLevel(null);
    }

    private List<Path> listErrorReportFiles() throws IOException
    {
        List<Path> ret;
        if (Files.isDirectory(TEST_LOG_DIR))
        {
            try (Stream<Path> files = Files.list(TEST_LOG_DIR))
            {
                ret = files
                    .filter(path -> path.getFileName().toString().startsWith("ErrorReport-"))
                    .sorted()
                    .collect(Collectors.toList());
            }
        }
        else
        {
            ret = List.of();
        }
        return ret;
    }

    private static void deleteDirectory(Path dirRef) throws IOException
    {
        if (Files.exists(dirRef))
        {
            try (Stream<Path> paths = Files.walk(dirRef))
            {
                for (Path path : paths.sorted(Comparator.reverseOrder()).collect(Collectors.toList()))
                {
                    Files.delete(path);
                }
            }
        }
    }
}
