package com.linbit.linstor.api.protobuf;

import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCall;
import com.linbit.linstor.core.LinStor;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.proto.javainternal.c2s.MsgIntApplyAuthTokenOuterClass.MsgIntApplyAuthToken;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;

@ProtobufApiCall(
    name = InternalApiConsts.API_APPLY_AUTH_TOKEN,
    description = "Applies an auth token received from the controller"
)
@Singleton
public class ApplyAuthToken implements ApiCall
{
    private static final FileAttribute<?> OWNER_ONLY = PosixFilePermissions.asFileAttribute(
        PosixFilePermissions.fromString("rw-------")
    );

    private final ErrorReporter errorReporter;
    private final Path authJsonPath;

    @Inject
    public ApplyAuthToken(ErrorReporter errorReporterRef)
    {
        this(errorReporterRef, Paths.get(LinStor.CONFIG_PATH, "auth.json"));
    }

    ApplyAuthToken(ErrorReporter errorReporterRef, Path authJsonPathRef)
    {
        errorReporter = errorReporterRef;
        authJsonPath = authJsonPathRef;
    }

    @Override
    public void execute(InputStream msgDataIn)
        throws IOException
    {
        MsgIntApplyAuthToken msg = MsgIntApplyAuthToken.parseDelimitedFrom(msgDataIn);
        String authToken = msg.getAuthToken();

        String json = "{\"token\": \"" + authToken + "\"}\n";
        replaceAuthJson(json.getBytes(StandardCharsets.UTF_8));

        errorReporter.logInfo("Auth token written to %s", authJsonPath);
    }

    /**
     * Clients read the file at any time, so it is never written in place: the content goes into a temporary
     * file that is then renamed over it. A reader gets either the complete old or the complete new file.
     *
     * The rename leaves a new file behind, so the owner, group and permissions of the replaced one are
     * carried over, as an administrator may have restricted who is allowed to read the token. Where the file
     * system has no POSIX attributes (Windows), the new file gets what its directory passes on.
     */
    private synchronized void replaceAuthJson(byte[] contentRef) throws IOException
    {
        Path tmpPath = authJsonPath.resolveSibling(authJsonPath.getFileName() + ".tmp");
        @Nullable PosixFileAttributes replacedAttrs = readPosixAttributes(authJsonPath);
        try
        {
            // a satellite that was killed while writing leaves its temporary file behind
            Files.deleteIfExists(tmpPath);
            if (replacedAttrs == null)
            {
                // the first token (or no POSIX attributes): the defaults of every other newly created file
                Files.write(tmpPath, contentRef);
            }
            else
            {
                // the token must not be readable by more users than the replaced file allows, not even briefly
                Files.createFile(tmpPath, OWNER_ONLY);
                Files.write(tmpPath, contentRef);

                PosixFileAttributeView tmpView = Files.getFileAttributeView(tmpPath, PosixFileAttributeView.class);
                tmpView.setOwner(replacedAttrs.owner());
                tmpView.setGroup(replacedAttrs.group());
                tmpView.setPermissions(replacedAttrs.permissions());
            }
            Files.move(tmpPath, authJsonPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }
        catch (IOException | RuntimeException exc)
        {
            try
            {
                Files.deleteIfExists(tmpPath);
            }
            catch (IOException deleteExc)
            {
                exc.addSuppressed(deleteExc);
            }
            throw exc;
        }
    }

    private static @Nullable PosixFileAttributes readPosixAttributes(Path pathRef) throws IOException
    {
        @Nullable PosixFileAttributes attrs = null;
        if (pathRef.getFileSystem().supportedFileAttributeViews().contains("posix"))
        {
            try
            {
                attrs = Files.readAttributes(pathRef, PosixFileAttributes.class);
            }
            catch (NoSuchFileException ignored)
            {
                // no file to replace yet
            }
        }
        return attrs;
    }
}
