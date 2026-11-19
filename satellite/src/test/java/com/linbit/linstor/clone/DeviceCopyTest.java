package com.linbit.linstor.clone;

import com.linbit.extproc.ExtCmd;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.clone.DeviceCopy.Config;
import com.linbit.linstor.clone.DeviceCopy.Tool;
import com.linbit.linstor.propscon.ReadOnlyProps;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.kinds.ExtTools;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.storage.utils.DeviceStatUtils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.Test;
import org.mockito.MockedStatic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

public class DeviceCopyTest
{
    private static final String SRC = "/dev/vg/src";
    private static final String TGT = "/dev/vg/tgt";

    private static final String[] QEMU_IMG_CMD = {
        "qemu-img", "convert", "-f", "raw", "-O", "raw", "-n", "-t", "none", "-T", "none", "-m", "16", "-W", SRC, TGT
    };
    private static final String[] DD_CMD = {
        "dd", "if=" + SRC, "of=" + TGT, "bs=64k", "conv=nocreat", "oflag=direct"
    };

    private static final ExtToolsInfo QEMU_IMG_8 = new ExtToolsInfo(ExtTools.QEMU_IMG, true, 8, 2, null, List.of());

    private static PriorityProps props(String... keyValues)
    {
        ReadOnlyProps props = mock(ReadOnlyProps.class);
        for (int idx = 0; idx < keyValues.length; idx += 2)
        {
            when(props.getProp(keyValues[idx], ApiConsts.NAMESPC_CLONE)).thenReturn(keyValues[idx + 1]);
        }
        return new PriorityProps(props);
    }

    @Test
    public void autoPrefersQemuImg() throws Exception
    {
        Config config = DeviceCopy.resolveConfig(props(), QEMU_IMG_8);

        assertThat(config).isEqualTo(new Config(Tool.QEMU_IMG, false, "64k", 16, true));
        assertThat(DeviceCopy.command(config, SRC, TGT, false)).containsExactly(QEMU_IMG_CMD);
    }

    @Test
    public void zerosAreSkippedOnTargetReadingAsZeros() throws Exception
    {
        Config config = DeviceCopy.resolveConfig(props(), QEMU_IMG_8);

        // otherwise qemu-img writes the zeros as data, where the target does not support write-zeroes (thin LVs)
        assertThat(DeviceCopy.command(config, SRC, TGT, true)).containsExactly(
            "qemu-img", "convert", "-f", "raw", "-O", "raw", "-n", "-t", "none", "-T", "none", "-m", "16", "-W",
            "--target-is-zero", SRC, TGT
        );
    }

    @Test
    public void oldQemuImgNotUsedOnTargetReadingAsZeros() throws Exception
    {
        // no --target-is-zero before 5.0
        ExtToolsInfo qemuImg4 = new ExtToolsInfo(ExtTools.QEMU_IMG, true, 4, 2, null, List.of());
        Config config = DeviceCopy.resolveConfig(props(), qemuImg4);

        assertThat(DeviceCopy.command(config, SRC, TGT, false)).containsExactly(QEMU_IMG_CMD);
        assertThat(DeviceCopy.command(config, SRC, TGT, true)).containsExactly(
            "dd", "if=" + SRC, "of=" + TGT, "bs=64k", "conv=nocreat,sparse", "oflag=direct"
        );

        // pinned: qemu-img it is, even if it allocates the whole target
        Config pinned = DeviceCopy.resolveConfig(
            props(ApiConsts.KEY_CLONE_TOOL, ApiConsts.VAL_CLONE_TOOL_QEMU_IMG),
            qemuImg4
        );
        assertThat(DeviceCopy.command(pinned, SRC, TGT, true)).containsExactly(QEMU_IMG_CMD);
    }

    @Test
    public void autoUsesDdWithoutQemuImg() throws Exception
    {
        Config config = DeviceCopy.resolveConfig(props(ApiConsts.KEY_CLONE_DD_BLOCKSIZE, "1M"), null);

        assertThat(config.tool()).isEqualTo(Tool.DD);
        assertThat(DeviceCopy.command(config, SRC, TGT, false)).containsExactly(
            "dd", "if=" + SRC, "of=" + TGT, "bs=1M", "conv=nocreat", "oflag=direct"
        );
    }

    @Test
    public void pinnedDdIgnoresQemuImg() throws Exception
    {
        Config config = DeviceCopy.resolveConfig(
            props(ApiConsts.KEY_CLONE_TOOL, ApiConsts.VAL_CLONE_TOOL_DD),
            QEMU_IMG_8
        );

        assertThat(DeviceCopy.command(config, SRC, TGT, false)).containsExactly(DD_CMD);
    }

    @Test
    public void pinnedQemuImgUsesParallelRequests() throws Exception
    {
        Config config = DeviceCopy.resolveConfig(
            props(
                ApiConsts.KEY_CLONE_TOOL, ApiConsts.VAL_CLONE_TOOL_QEMU_IMG,
                ApiConsts.KEY_CLONE_PARALLEL_REQUESTS, "4"
            ),
            QEMU_IMG_8
        );

        assertThat(DeviceCopy.command(config, SRC, TGT, false)).contains("qemu-img").containsSequence("-m", "4");
    }

    @Test
    public void pinnedQemuImgFailsIfNotInstalled()
    {
        assertThatThrownBy(
            () -> DeviceCopy.resolveConfig(
                props(ApiConsts.KEY_CLONE_TOOL, ApiConsts.VAL_CLONE_TOOL_QEMU_IMG),
                new ExtToolsInfo(ExtTools.QEMU_IMG, false, null, null, null, List.of("not found"))
            )
        )
            .isInstanceOf(StorageException.class)
            .hasMessageContaining("qemu-img is not installed");
    }

    /**
     * Runs {@link DeviceCopy#copy} with the command exiting with the given exit code.
     *
     * @return the executed commands
     */
    private List<String[]> copy(Config config, int exitCode) throws Exception
    {
        List<String[]> executed = new ArrayList<>();
        ExtCmd extCmd = mock(ExtCmd.class);
        when(extCmd.setIoProgressMode(anyBoolean(), anyCollection())).thenReturn(extCmd);
        when(extCmd.exec(any(String[].class))).thenAnswer(inv ->
        {
            String[] cmd = (String[]) inv.getRawArguments()[0];
            executed.add(cmd);
            return new OutputData(cmd, new byte[0], "some error".getBytes(StandardCharsets.UTF_8), exitCode);
        });
        ExtCmdFactory extCmdFactory = mock(ExtCmdFactory.class);
        when(extCmdFactory.create()).thenReturn(extCmd);

        try (MockedStatic<DeviceStatUtils> statUtils = mockStatic(DeviceStatUtils.class))
        {
            statUtils.when(() -> DeviceStatUtils.resolveSysStatFiles(any(), any())).thenReturn(Set.of());
            DeviceCopy.copy(extCmdFactory, config, SRC, TGT);
        }
        return executed;
    }

    @Test
    public void copyRunsQemuImg() throws Exception
    {
        List<String[]> executed = copy(new Config(Tool.QEMU_IMG, false, "64k", 16, true), 0);

        assertThat(executed).hasSize(1);
        // never --target-is-zero: the target of a synchronous copy does not read as zeros
        assertThat(executed.get(0)).containsExactly(QEMU_IMG_CMD);
    }

    @Test
    public void copyFailsWithoutRetryIfQemuImgFails()
    {
        List<String[]> executed = new ArrayList<>();
        assertThatThrownBy(() -> executed.addAll(copy(new Config(Tool.QEMU_IMG, false, "64k", 16, true), 1)))
            .isInstanceOf(StorageException.class)
            // tells how to get out of it
            .hasMessageContaining("Clone/Tool");
    }

    @Test
    public void copyRunsDd() throws Exception
    {
        List<String[]> executed = copy(new Config(Tool.DD, false, "64k", 16, true), 0);

        assertThat(executed).hasSize(1);
        assertThat(executed.get(0)).containsExactly(DD_CMD);
    }
}
