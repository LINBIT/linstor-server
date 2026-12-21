package com.linbit.linstor.layer.luks;

import com.linbit.ChildProcessTimeoutException;
import com.linbit.extproc.ExtCmd;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.extproc.ExtCmdUtils;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.core.apicallhandler.StltExtToolsChecker;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.adapter.luks.LuksVlmData;
import com.linbit.linstor.storage.kinds.ExtTools;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.storage.kinds.ExtToolsInfo.Version;
import com.linbit.linstor.storage.utils.DeviceStatUtils;
import com.linbit.linstor.storage.utils.Luks;
import com.linbit.utils.ShellUtils;
import com.linbit.utils.StringUtils;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Singleton
public class CryptSetupCommands implements Luks
{
    private static final String CRYPTSETUP = "cryptsetup";
    private static final String CRYPT_PREFIX = "Linstor-Crypt-";
    private static final Version V2_1_0 = new Version(2, 1, 0);
    private static final Version V2_0_0 = new Version(2, 0, 0);
    private static final String PBDKF_MAX_MEMORY_KIB = "262144";  // 256 MiB

    @SuppressWarnings("unused")
    private final ErrorReporter errorReporter;
    private final ExtCmdFactory extCmdFactory;
    private final @Nullable Version version;

    @Inject
    public CryptSetupCommands(
        ExtCmdFactory extCmdFactoryRef,
        ErrorReporter errorReporterRef,
        StltExtToolsChecker extToolsCheckerRef
    )
    {
        extCmdFactory = extCmdFactoryRef;
        errorReporter = errorReporterRef;

        ExtToolsInfo cryptSetupInfo = extToolsCheckerRef.getExternalTools(false).get(ExtTools.CRYPT_SETUP);
        if (cryptSetupInfo != null)
        {
            version = cryptSetupInfo.getVersion();
        }
        else
        {
            version = null;
        }

    }

    @Override
    public String createLuksDevice(
        final String dev,
        final byte[] cryptKey,
        final String identifier,
        final List<String> additionalOptions
    )
        throws StorageException
    {
        try
        {
            final ExtCmd extCommand = extCmdFactory.create();

            List<String> checkedAdditionalOptions = ShellUtils.excludeArguments(
                additionalOptions,
                new ShellUtils.ExcludeArgsEntry("--pbkdf-memory", 1)
            );

            ArrayList<String> command = new ArrayList<>();
            command.add(CRYPTSETUP);
            command.add("-q");
            command.add("luksFormat");
            command.addAll(checkedAdditionalOptions);
            if (version.greaterOrEqual(V2_0_0))
            {
                command.add("--pbkdf-memory");
                command.add(PBDKF_MAX_MEMORY_KIB); // in kib
            }
            command.add(dev);

            OutputStream outputStream = extCommand.exec(
                ProcessBuilder.Redirect.PIPE,
                null,
                command.toArray(new String[command.size()])
            );
            outputStream.write(cryptKey);
            outputStream.write('\n');
            outputStream.flush();

            OutputData output = extCommand.syncProcess();
            outputStream.close(); // just to be sure and get rid of the java warning

            ExtCmdUtils.checkExitCode(
                output,
                StorageException::new,
                "LuksFormat failed"
            );
        }
        catch (IOException ioExc)
        {
            throw new StorageException(
                "Failed to initialize crypt device",
                ioExc
            );
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException(
                "Initializing dm-crypt device timed out",
                exc
            );
        }
        return getLuksVolumePath(identifier);
    }

    @Override
    public void openLuksDevice(
        final String dev,
        final String targetIdentifier,
        final byte[] cryptKey,
        final boolean readOnly,
        final List<String> additionalOptions
    )
        throws StorageException
    {
        try
        {
            final ExtCmd extCommand = extCmdFactory.create();

            List<String> checkedAdditionalOptions = ShellUtils.excludeArguments(
                additionalOptions,
                new ShellUtils.ExcludeArgsEntry("--tries", 1),
                new ShellUtils.ExcludeArgsEntry("--readonly", 0)
            );

            List<String> cmd = new ArrayList<>(10);
            cmd.add(CRYPTSETUP);
            cmd.add("open");
            cmd.addAll(checkedAdditionalOptions);
            cmd.add("--tries");
            cmd.add("1");
            if (readOnly)
            {
                cmd.add("--readonly");
            }
            cmd.add(dev);
            cmd.add(CRYPT_PREFIX + targetIdentifier);

            // open cryptsetup
            OutputStream outputStream = extCommand.exec(
                ProcessBuilder.Redirect.PIPE,
                null,
                cmd.toArray(new String[cmd.size()])
            );
            outputStream.write(cryptKey);
            outputStream.write('\n');
            outputStream.flush();

            OutputData outputData = extCommand.syncProcess();
            outputStream.close(); // just to be sure and get rid of the java warning

            ExtCmdUtils.checkExitCode(
                outputData,
                StorageException::new,
                "Failed to open dm-crypt device '" + CRYPT_PREFIX + targetIdentifier + "'"
            );
        }
        catch (IOException ioExc)
        {
            throw new StorageException(
                "Failed to initialize dm-crypt",
                ioExc
            );
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException(
                "Initializing dm-crypt device timed out",
                exc
            );
        }
    }

    @Override
    public void closeLuksDevice(String identifier) throws StorageException
    {
        try
        {
            final ExtCmd extCommand = extCmdFactory.create();

            OutputData outputData = extCommand.exec(CRYPTSETUP, "close", CRYPT_PREFIX + identifier);
            ExtCmdUtils.checkExitCode(
                outputData,
                StorageException::new,
                "Failed to close dm-crypt device '" + CRYPT_PREFIX + identifier + "'"
            );
        }
        catch (IOException ioExc)
        {
            throw new StorageException(
                "Failed to initialize dm-crypt",
                ioExc
            );
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException(
                "Initializing dm-crypt device timed out",
                exc
            );
        }
    }

    /**
     * Erases all keyslots of the given LUKS device ("{@code cryptsetup -q luksErase backingDevice}"). Without a
     * keyslot the volume key cannot be recovered, which makes the encrypted data permanently inaccessible.
     *
     * The LUKS header itself is kept, i.e. the device is still recognized as a LUKS device afterwards. The command
     * fails if the device has no LUKS header, and succeeds if the keyslots are already erased.
     */
    public void eraseKeyslots(String backingDeviceRef) throws StorageException
    {
        try
        {
            // writing to a thick-LVM origin with active COW snapshots is amplified by a copy-out
            // per snapshot and can take arbitrarily long; watch I/O progress instead of enforcing
            // a fixed wall-clock timeout
            final ExtCmd extCommand = extCmdFactory.create().setIoProgressMode(
                true,
                DeviceStatUtils.resolveSysStatFiles(extCmdFactory, Collections.singletonList(backingDeviceRef))
            );

            OutputData outputData = extCommand.exec(
                CRYPTSETUP,
                "-q", // do not ask for confirmation
                "luksErase",
                backingDeviceRef
            );
            ExtCmdUtils.checkExitCode(
                outputData,
                StorageException::new,
                "Failed to erase LUKS keyslots of device '" + backingDeviceRef + "'"
            );
        }
        catch (IOException ioExc)
        {
            throw new StorageException(
                "Failed to erase LUKS keyslots of device '" + backingDeviceRef + "'",
                ioExc
            );
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException(
                "Erasing LUKS keyslots of device '" + backingDeviceRef + "' timed out",
                exc
            );
        }
    }

    public boolean hasLuksFormat(LuksVlmData<Resource> vlmData) throws StorageException
    {
        return hasLuksFormat(vlmData.getDataDevice());
    }

    /**
     * Returns true if the given device exists and has a LUKS header ("{@code cryptsetup isLuks device}").
     */
    public boolean hasLuksFormat(String device) throws StorageException
    {
        boolean hasLuks = false;

        ExtCmd extCmd = extCmdFactory.create();
        try
        {
            OutputData outputData = extCmd.exec(CRYPTSETUP, "isLuks", device);

            hasLuks = outputData.exitCode == 0;
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException(
                "Check if device is already luks-formatted timed out",
                exc
            );
        }
        catch (IOException exc)
        {
            throw new StorageException(
                "Failed to check if device is already luks-formatted",
                exc
            );
        }

        return hasLuks;
    }

    public boolean isOpen(String identifier) throws StorageException
    {
        boolean open = false;
        ExtCmd extCmd = extCmdFactory.create();
        try
        {
            OutputData outputData = extCmd.exec("dmsetup", "ls", "--target", "crypt");
            ExtCmdUtils.checkExitCode(
                outputData,
                StorageException::new,
                "Failed to list dm-crypt devices"
            );

            // just to make sure that "foo" does not match "foobar"
            Pattern pattern = Pattern.compile(
                "^" + Pattern.quote(CRYPT_PREFIX + identifier) + "\\s+",
                Pattern.MULTILINE
            );

            String stdOut = new String(outputData.stdoutData, StandardCharsets.UTF_8);
            Matcher matcher = pattern.matcher(stdOut.trim());
            open = matcher.find();
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException(
                "Listing open dm-crypt devices timed out",
                exc
            );
        }
        catch (IOException exc)
        {
            throw new StorageException(
                "Failed to list dm-crypt devices",
                exc
            );
        }
        return open;
    }

    public Set<String> getActiveFlags(String identifier) throws StorageException
    {
        Set<String> flags = new HashSet<>();
        ExtCmd extCmd = extCmdFactory.create();
        try
        {
            OutputData outputData = extCmd.exec(CRYPTSETUP, "status", CRYPT_PREFIX + identifier);
            // exit code 0: device is active; 4: device inactive. Anything else: real error.
            if (outputData.exitCode == 0)
            {
                String stdOut = new String(outputData.stdoutData, StandardCharsets.UTF_8);
                for (String line : StringUtils.split(stdOut, "\n"))
                {
                    String trimmed = line.trim();
                    if (trimmed.startsWith("flags:"))
                    {
                        String remainder = trimmed.substring("flags:".length()).trim();
                        if (!remainder.isEmpty())
                        {
                            for (String tok : StringUtils.split(remainder, "\\s+"))
                            {
                                if (!tok.isEmpty())
                                {
                                    flags.add(tok);
                                }
                            }
                        }
                        break;
                    }
                }
            }
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException("cryptsetup status timed out", exc);
        }
        catch (IOException exc)
        {
            throw new StorageException("Failed to query cryptsetup status", exc);
        }
        return flags;
    }

    public void grow(LuksVlmData<Resource> vlmDataRef, byte[] passphrase) throws StorageException
    {
        resize(vlmDataRef, null, passphrase);
    }

    public void shrink(LuksVlmData<Resource> vlmDataRef, byte[] passphrase) throws StorageException
    {
        resize(
            vlmDataRef,
            vlmDataRef.getExpectedSize() * 2, // expectedSize is in KiB, cryptsetup needs size in 512 byte-sectors
            passphrase
        );
    }

    public void changeKey(String dev, byte[] oldPassphrase, byte[] newPassphrase) throws StorageException
    {
        try
        {
            final ExtCmd extCommand = extCmdFactory.create();

            ArrayList<String> command = new ArrayList<>();
            command.add(CRYPTSETUP);
            command.add("luksChangeKey");
            if (version.greaterOrEqual(V2_0_0))
            {
                command.add("--pbkdf-memory");
                command.add(PBDKF_MAX_MEMORY_KIB); // in kib
            }
            command.add("--tries");
            command.add("1");
            command.add(dev);
            command.add("-S");
            command.add("0");

            // open cryptsetup
            OutputStream outputStream = extCommand.exec(
                ProcessBuilder.Redirect.PIPE,
                null,
                command.toArray(new String[0])
            );
            outputStream.write(oldPassphrase);
            outputStream.write('\n');
            outputStream.write(newPassphrase);
            outputStream.write('\n');
            outputStream.write(newPassphrase);
            outputStream.write('\n');
            outputStream.flush();

            OutputData outputData = extCommand.syncProcess();
            outputStream.close(); // just to be sure and get rid of the java warning

            errorReporter.logInfo("cryptsetup changed key for " + dev);
            ExtCmdUtils.checkExitCode(
                outputData,
                StorageException::new,
                "Failed to change key on dm-crypt device '" + dev + "'"
            );
        }
        catch (IOException ioExc)
        {
            throw new StorageException(
                "Failed to change key on " + dev,
                ioExc
            );
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException(
                "cryptsetup change key on " + dev + " timed out",
                exc
            );
        }
    }

    private void resize(LuksVlmData<Resource> vlmDataRef, @Nullable Long sizeRef, byte[] passphraseRef)
        throws StorageException
    {
        ExtCmd extCmd = extCmdFactory.create();
        try
        {
            final ExtCmd extCommand = extCmdFactory.create();

            List<String> cmd = new ArrayList<>();
            cmd.add(CRYPTSETUP);
            cmd.add("resize");
            if (sizeRef != null)
            {
                cmd.add("--size");
                cmd.add(Long.toString(sizeRef));
            }
            cmd.add(CRYPT_PREFIX + vlmDataRef.getIdentifier());

            String[] cmdArr = cmd.toArray(new String[0]);

            if (version.greaterOrEqual(V2_1_0))
            {
                OutputStream outputStream = extCommand.exec(
                    ProcessBuilder.Redirect.PIPE,
                    null,
                    cmdArr
                );
                outputStream.write(passphraseRef);
                outputStream.write('\n');
                outputStream.flush();

                OutputData output = extCommand.syncProcess();
                outputStream.close(); // just to be sure and get rid of the java warning

                ExtCmdUtils.<StorageException>checkExitCode(
                    output,
                    StorageException::new,
                    "Luks resize failed"
                );
            }
            else
            {
                extCmd.exec(cmdArr);
            }
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new StorageException(
                "Resizing crypt-device timed out",
                exc
            );
        }
        catch (IOException exc)
        {
            throw new StorageException(
                "Failed to resize crypt devices",
                exc
            );
        }
    }

    @Override
    public String getLuksVolumePath(String identifier)
    {
        return "/dev/mapper/" + CRYPT_PREFIX + identifier;
    }
}
