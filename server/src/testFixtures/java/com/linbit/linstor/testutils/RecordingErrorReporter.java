package com.linbit.linstor.testutils;

import com.linbit.linstor.LinStorException;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.logging.StderrErrorReporter;
import com.linbit.linstor.netcom.Peer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.slf4j.event.Level;

/**
 * {@link ErrorReporter} for unit tests that prints everything to stderr, so that the output of a failing test
 * shows what the tested code logged and reported.
 *
 * Additionally the warnings, the logged errors and the reported {@link Throwable}s are kept for assertions.
 * {@link #reset()} forgets them, so that one instance can be shared by all tests of a class.
 */
public class RecordingErrorReporter extends StderrErrorReporter
{
    private static final String REPORT_ID_PREFIX = "RECORDED-REPORT-";

    private final List<String> warnings = Collections.synchronizedList(new ArrayList<>());
    private final List<String> errors = Collections.synchronizedList(new ArrayList<>());
    private final List<Throwable> reports = Collections.synchronizedList(new ArrayList<>());

    public RecordingErrorReporter(String moduleNameRef)
    {
        super(moduleNameRef);
    }

    /**
     * @return The id that is returned for the report with the given index. The first report after the
     *     construction or after a {@link #reset()} has the index 0.
     */
    public static String getReportId(int reportIdxRef)
    {
        return REPORT_ID_PREFIX + reportIdxRef;
    }

    /**
     * Forgets everything that was recorded so far. The next report gets the index 0 again.
     */
    public void reset()
    {
        warnings.clear();
        errors.clear();
        reports.clear();
    }

    /**
     * @return The formatted messages of all {@link #logWarning(String, Object...)} calls
     */
    public List<String> getWarnings()
    {
        return new ArrayList<>(warnings);
    }

    /**
     * @return The formatted messages of all {@link #logError(String, Object...)} calls
     */
    public List<String> getErrors()
    {
        return new ArrayList<>(errors);
    }

    /**
     * @return Everything that was passed to one of the reportError or reportProblem methods
     */
    public List<Throwable> getReports()
    {
        return new ArrayList<>(reports);
    }

    @Override
    public void logWarning(String formatRef, Object... argsRef)
    {
        super.logWarning(formatRef, argsRef);
        warnings.add(String.format(formatRef, argsRef));
    }

    @Override
    public void logError(String formatRef, Object... argsRef)
    {
        super.logError(formatRef, argsRef);
        errors.add(String.format(formatRef, argsRef));
    }

    // the remaining reportError overloads of StderrErrorReporter end up in one of the next two methods

    @Override
    public String reportError(Throwable errorInfoRef, @Nullable Peer clientRef, String contextInfoRef)
    {
        super.reportError(errorInfoRef, clientRef, contextInfoRef);
        return record(errorInfoRef);
    }

    @Override
    public String reportError(
        Level logLevelRef,
        Throwable errorInfoRef,
        @Nullable Peer clientRef,
        @Nullable String contextInfoRef
    )
    {
        super.reportError(logLevelRef, errorInfoRef, clientRef, contextInfoRef);
        return record(errorInfoRef);
    }

    @Override
    public String reportProblem(
        Level logLevelRef,
        LinStorException errorInfoRef,
        @Nullable Peer clientRef,
        String contextInfoRef
    )
    {
        super.reportProblem(logLevelRef, errorInfoRef, clientRef, contextInfoRef);
        return record(errorInfoRef);
    }

    private String record(Throwable errorInfoRef)
    {
        String reportId;
        synchronized (reports)
        {
            reportId = getReportId(reports.size());
            reports.add(errorInfoRef);
        }
        return reportId;
    }
}
