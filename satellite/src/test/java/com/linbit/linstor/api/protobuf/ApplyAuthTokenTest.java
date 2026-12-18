package com.linbit.linstor.api.protobuf;

import com.linbit.linstor.proto.javainternal.c2s.MsgIntApplyAuthTokenOuterClass.MsgIntApplyAuthToken;
import com.linbit.linstor.testutils.EmptyErrorReporter;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ApplyAuthTokenTest
{
    @Rule
    public TemporaryFolder tmpDir = new TemporaryFolder();

    private Path authJson;
    private Path tmpFile;
    private ApplyAuthToken applyAuthToken;

    @Before
    public void setUp()
    {
        authJson = tmpDir.getRoot().toPath().resolve("auth.json");
        tmpFile = tmpDir.getRoot().toPath().resolve("auth.json.tmp");
        applyAuthToken = new ApplyAuthToken(new EmptyErrorReporter(), authJson);
    }

    @Test
    public void writesTheFirstTokenWithDefaultPermissions() throws Exception
    {
        apply("first");

        assertThat(Files.readString(authJson)).isEqualTo(json("first"));
        assertThat(permissions(authJson)).isEqualTo(defaultPermissions());
        assertThat(tmpFile).doesNotExist();
    }

    @Test
    public void replacesTheFileInsteadOfWritingInPlace() throws Exception
    {
        apply("old");
        Object oldFileKey = fileKey(authJson);

        try (InputStream oldReader = Files.newInputStream(authJson))
        {
            apply("new");

            // whoever opened the file before still reads the complete old content
            assertThat(new String(oldReader.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo(json("old"));
            assertThat(fileKey(authJson)).isNotEqualTo(oldFileKey);
        }
        assertThat(Files.readString(authJson)).isEqualTo(json("new"));
        assertThat(tmpFile).doesNotExist();
    }

    @Test
    public void keepsThePermissionsOfTheReplacedFile() throws Exception
    {
        apply("first");

        // more restrictive, less restrictive and not writable at all
        for (String perms : new String[] {"rw-------", "rw-r-----", "rw-rw-rw-", "r--r-----"})
        {
            Files.setPosixFilePermissions(authJson, PosixFilePermissions.fromString(perms));

            apply(perms);

            assertThat(Files.readString(authJson)).isEqualTo(json(perms));
            assertThat(permissions(authJson)).isEqualTo(perms);
        }
    }

    @Test
    public void removesATemporaryFileLeftBehind() throws Exception
    {
        Files.writeString(tmpFile, "{\"token\": \"incompl");
        Files.setPosixFilePermissions(tmpFile, PosixFilePermissions.fromString("r--------"));

        apply("token");

        assertThat(Files.readString(authJson)).isEqualTo(json("token"));
        assertThat(permissions(authJson)).isEqualTo(defaultPermissions());
        assertThat(tmpFile).doesNotExist();
    }

    @Test
    public void removesTheTemporaryFileIfReplacingFails() throws Exception
    {
        // a rename can not replace a directory with a file
        Files.createDirectory(authJson);

        assertThatThrownBy(() -> apply("token")).isInstanceOf(IOException.class);

        assertThat(authJson).isDirectory();
        assertThat(tmpFile).doesNotExist();
    }

    private void apply(String token) throws IOException
    {
        ByteArrayOutputStream msgData = new ByteArrayOutputStream();
        MsgIntApplyAuthToken.newBuilder().setAuthToken(token).build().writeDelimitedTo(msgData);
        applyAuthToken.execute(new ByteArrayInputStream(msgData.toByteArray()));
    }

    private String json(String token)
    {
        return "{\"token\": \"" + token + "\"}\n";
    }

    private String permissions(Path path) throws IOException
    {
        return PosixFilePermissions.toString(Files.getPosixFilePermissions(path));
    }

    /**
     * The permissions a new file gets from the umask of the test process.
     */
    private String defaultPermissions() throws IOException
    {
        return permissions(tmpDir.newFile().toPath());
    }

    private Object fileKey(Path path) throws IOException
    {
        return Files.readAttributes(path, BasicFileAttributes.class).fileKey();
    }
}
