/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.storm.daemon.supervisor;

import com.sun.security.auth.module.UnixSystem;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.Collections;
import java.util.OptionalLong;
import org.apache.storm.Config;
import org.apache.storm.utils.Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class AdvancedFSOpsTest {
    @TempDir
    Path tempDir;

    @Test
    public void testAtomicWriteReplacesSymlinkWithoutFollowingIt() throws Exception {
        assumeFalse(Utils.isOnWindows());
        Path trustedTmpDir = Files.createDirectory(tempDir.resolve("trusted"));
        Path artifactsDir = Files.createDirectory(tempDir.resolve("artifacts"));
        Path target = tempDir.resolve("target");
        Path metadata = artifactsDir.resolve("worker.yaml");
        Files.write(target, "do not overwrite".getBytes(StandardCharsets.UTF_8));
        Files.createSymbolicLink(metadata, target);

        AdvancedFSOps ops = new AdvancedFSOps(Collections.emptyMap());
        ops.atomicWrite(metadata.toFile(), trustedTmpDir.toFile(), "new metadata");

        assertFalse(Files.isSymbolicLink(metadata));
        assertEquals("new metadata", new String(Files.readAllBytes(metadata), StandardCharsets.UTF_8));
        assertEquals("do not overwrite", new String(Files.readAllBytes(target), StandardCharsets.UTF_8));
    }

    @Test
    public void testAtomicWriteKeepsDefaultPermissionsAndLeavesNoTempFile() throws Exception {
        assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        Path trustedTmpDir = Files.createDirectory(tempDir.resolve("trusted"));
        Path reference = Files.createFile(tempDir.resolve("reference"));
        Path metadata = tempDir.resolve("worker.yaml");

        AdvancedFSOps ops = new AdvancedFSOps(Collections.emptyMap());
        ops.atomicWrite(metadata.toFile(), trustedTmpDir.toFile(), "metadata");

        assertEquals(Files.getPosixFilePermissions(reference), Files.getPosixFilePermissions(metadata));
        assertEquals(0, trustedTmpDir.toFile().list().length);
    }

    @Test
    public void testAtomicWriteUsesGroupOfDestinationDirectory() throws Exception {
        assumeFalse(Utils.isOnWindows());
        UnixSystem user = new UnixSystem();
        // only a group that the current user is a member of can be set
        OptionalLong otherGroup = Arrays.stream(user.getGroups()).filter(gid -> gid != user.getGid()).findFirst();
        assumeTrue(otherGroup.isPresent());
        int gid = (int) otherGroup.getAsLong();
        Path trustedTmpDir = Files.createDirectory(tempDir.resolve("topology"));
        Path portDir = Files.createDirectory(trustedTmpDir.resolve("6700"));
        Files.setAttribute(portDir, "unix:gid", gid);
        Path metadata = portDir.resolve("worker.yaml");

        // the logviewer may only have access through this group
        runAsUserOps().atomicWrite(metadata.toFile(), trustedTmpDir.toFile(), "metadata");

        assertEquals(gid, Files.getAttribute(metadata, "unix:gid"));
    }

    @Test
    public void testRestrictWriteToOwnerKeepsReadAndTraverse() throws Exception {
        assumeFalse(Utils.isOnWindows());
        Path dir = Files.createDirectory(tempDir.resolve("topology"));
        Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwxrwxrwx"));

        AdvancedFSOps.make(Collections.emptyMap()).restrictWriteToOwner(dir.toFile());
        assertEquals("rwxrwxrwx", PosixFilePermissions.toString(Files.getPosixFilePermissions(dir)));

        // the worker needs to pass through the directory to get to its port directory
        runAsUserOps().restrictWriteToOwner(dir.toFile());
        assertEquals("rwxr-xr-x", PosixFilePermissions.toString(Files.getPosixFilePermissions(dir)));
    }

    @Test
    public void testForceMkdirTrusted() throws Exception {
        assumeFalse(Utils.isOnWindows());
        AdvancedFSOps ops = runAsUserOps();
        Path dir = tempDir.resolve("topology");

        ops.forceMkdirTrusted(dir.toFile());
        assertTrue(Files.isDirectory(dir));

        // an existing directory of our own is accepted and secured
        Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwxrwxr-x"));
        ops.forceMkdirTrusted(dir.toFile());
        assertEquals("rwxr-xr-x", PosixFilePermissions.toString(Files.getPosixFilePermissions(dir)));

        // a link is rejected and the permissions of its target are not touched
        Path target = Files.createDirectory(tempDir.resolve("target"));
        Files.setPosixFilePermissions(target, PosixFilePermissions.fromString("rwxrwxr-x"));
        Path link = Files.createSymbolicLink(tempDir.resolve("link"), target);
        assertThrows(IOException.class, () -> ops.forceMkdirTrusted(link.toFile()));
        assertEquals("rwxrwxr-x", PosixFilePermissions.toString(Files.getPosixFilePermissions(target)));

        Path file = Files.createFile(tempDir.resolve("file"));
        assertThrows(IOException.class, () -> ops.forceMkdirTrusted(file.toFile()));
    }

    @Test
    public void testForceMkdirTrustedRejectsDirectoryOfAnotherUser() throws Exception {
        assumeFalse(Utils.isOnWindows());
        // "/" belongs to root, which is another user unless the tests run as root
        File foreign = new File("/");
        assumeFalse(new UnixSystem().getUid() == 0);

        assertThrows(IOException.class, () -> runAsUserOps().forceMkdirTrusted(foreign));
    }

    private static AdvancedFSOps runAsUserOps() {
        return AdvancedFSOps.make(Collections.singletonMap(Config.SUPERVISOR_RUN_WORKER_AS_USER, true));
    }

    @Test
    public void testAtomicWriteCleansUpWhenDestinationIsDirectory() throws Exception {
        Path trustedTmpDir = Files.createDirectory(tempDir.resolve("trusted"));
        Path metadata = Files.createDirectory(tempDir.resolve("worker.yaml"));
        Files.createFile(metadata.resolve("child"));

        AdvancedFSOps ops = new AdvancedFSOps(Collections.emptyMap());

        assertThrows(IOException.class,
            () -> ops.atomicWrite(metadata.toFile(), trustedTmpDir.toFile(), "metadata"));
        assertEquals(0, trustedTmpDir.toFile().list().length);
    }
}
