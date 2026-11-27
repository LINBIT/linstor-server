package com.linbit.linstor.logging;

import com.linbit.linstor.annotation.Nullable;

import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Builds a {@link StdErrorReporter}. The default values include disabling the hasLogId
 * assertions within StdErrorReporter.
 */
public class StdErrorReporterTestBuilder
{
    private String moduleName = "TESTS";
    private Path logDir = Paths.get("build/test-logs");
    private boolean printStackTraces = true;
    private String nodeName = "";
    private @Nullable String logLevel = "INFO";
    private @Nullable String linstorLogLevel = "TRACE";
    private boolean enableHasLogIdAssertions = false; // no log id assertion in unit tests

    public StdErrorReporterTestBuilder()
    {
        // creates a builder with default values
    }

    public StdErrorReporter build()
    {
        return new StdErrorReporter(
            moduleName,
            logDir,
            printStackTraces,
            nodeName,
            logLevel,
            linstorLogLevel,
            enableHasLogIdAssertions
        );
    }

    public StdErrorReporterTestBuilder withModuleName(String moduleNameRef)
    {
        moduleName = moduleNameRef;
        return this;
    }

    public StdErrorReporterTestBuilder withLogDirectory(String logDirRef)
    {
        return withLogDirectory(Paths.get(logDirRef));
    }

    public StdErrorReporterTestBuilder withLogDirectory(Path logDirRef)
    {
        logDir = logDirRef;
        return this;
    }

    public StdErrorReporterTestBuilder withPrintStackTraces(boolean printStackTracesRef)
    {
        printStackTraces = printStackTracesRef;
        return this;
    }

    public StdErrorReporterTestBuilder withNodeName(String nodeNameRef)
    {
        nodeName = nodeNameRef;
        return this;
    }

    public StdErrorReporterTestBuilder withLogLevel(@Nullable String logLevelRef)
    {
        logLevel = logLevelRef;
        return this;
    }

    public StdErrorReporterTestBuilder withLinstorLogLevel(@Nullable String linstorLogLevelRef)
    {
        linstorLogLevel = linstorLogLevelRef;
        return this;
    }

    /**
     * Only for tests of the log id assertion itself. With <code>true</code> the reporter behaves like the one of the
     * controller and satellite: every log call, including those during construction, needs a log id if the JVM runs
     * with assertions enabled.
     */
    public StdErrorReporterTestBuilder withEnableHasLogIdAssertions(boolean enableHasLogIdAssertionsRef)
    {
        enableHasLogIdAssertions = enableHasLogIdAssertionsRef;
        return this;
    }
}
