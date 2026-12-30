/**
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.  The ASF licenses this file to you under the Apache License, Version
 * 2.0 (the "License"); you may not use this file except in compliance with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions
 * and limitations under the License.
 */

package org.apache.storm.daemon.supervisor;

import com.google.common.base.Joiner;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.apache.storm.Config;
import org.apache.storm.DaemonConfig;
import org.apache.storm.container.ResourceIsolationInterface;
import org.apache.storm.daemon.supervisor.BasicContainerTest.CommandRun;
import org.apache.storm.daemon.supervisor.Container.ContainerType;
import org.apache.storm.generated.LocalAssignment;
import org.apache.storm.generated.ProfileRequest;
import org.apache.storm.utils.ObjectReader;
import org.apache.storm.utils.Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.yaml.snakeyaml.Yaml;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.storm.metric.StormMetricsRegistry;

public class ContainerTest {
    private static final Joiner PATH_JOIN = Joiner.on(File.separator).skipNulls();
    private static final String DOUBLE_SEP = File.separator + File.separator;

    static String asAbsPath(String... parts) {
        return (File.separator + PATH_JOIN.join(parts)).replace(DOUBLE_SEP, File.separator);
    }

    static File asAbsFile(String... parts) {
        return new File(asAbsPath(parts));
    }

    static String asPath(String... parts) {
        return PATH_JOIN.join(parts);
    }

    public static File asFile(String... parts) {
        return new File(asPath(parts));
    }

    @Test
    public void testKill() throws Exception {
        final String topoId = "test_topology";
        final Map<String, Object> superConf = new HashMap<>();
        AdvancedFSOps ops = mock(AdvancedFSOps.class);
        when(ops.doRequiredTopoFilesExist(superConf, topoId)).thenReturn(true);
        LocalAssignment la = new LocalAssignment();
        la.set_topology_id(topoId);
        MockResourceIsolationManager iso = new MockResourceIsolationManager();
        String workerId = "worker-id";
        MockContainer mc = new MockContainer(ContainerType.LAUNCH, superConf,
            "SUPERVISOR", 6628, 8080, la, iso, workerId, new HashMap<>(), ops, new StormMetricsRegistry());
        iso.allWorkerIds.add(workerId);

        assertEquals(Collections.EMPTY_LIST, iso.killedWorkerIds);
        assertEquals(Collections.EMPTY_LIST, iso.forceKilledWorkerIds);

        mc.kill();
        assertEquals(iso.allWorkerIds, iso.killedWorkerIds);
        assertEquals(Collections.EMPTY_LIST, iso.forceKilledWorkerIds);
        iso.killedWorkerIds.clear();

        mc.forceKill();
        assertEquals(Collections.EMPTY_LIST, iso.killedWorkerIds);
        assertEquals(iso.allWorkerIds, iso.forceKilledWorkerIds);
    }

    @Test
    public void testSetup() throws Exception {
        final int port = 8080;
        final String topoId = "test_topology";
        final String workerId = "worker_id";
        final String user = "me";
        final String stormLocal = asAbsPath("tmp", "testing");
        final File workerArtifacts = asAbsFile(stormLocal, topoId, String.valueOf(port));
        final File logMetadataFile = new File(workerArtifacts, "worker.yaml");
        final File workerUserFile = asAbsFile(stormLocal, "workers-users", workerId);
        final File workerRoot = asAbsFile(stormLocal, "workers", workerId);
        final File distRoot = asAbsFile(stormLocal, "supervisor", "stormdist", topoId);

        final Map<String, Object> topoConf = new HashMap<>();
        final List<String> topoUsers = Arrays.asList("t-user-a", "t-user-b");
        final List<String> logUsers = Arrays.asList("l-user-a", "l-user-b");

        final List<String> topoGroups = Arrays.asList("t-group-a", "t-group-b");
        final List<String> logGroups = Arrays.asList("l-group-a", "l-group-b");

        topoConf.put(DaemonConfig.LOGS_GROUPS, logGroups);
        topoConf.put(Config.TOPOLOGY_GROUPS, topoGroups);
        topoConf.put(DaemonConfig.LOGS_USERS, logUsers);
        topoConf.put(Config.TOPOLOGY_USERS, topoUsers);

        final Map<String, Object> superConf = new HashMap<>();
        superConf.put(Config.STORM_LOCAL_DIR, stormLocal);
        superConf.put(Config.STORM_WORKERS_ARTIFACTS_DIR, stormLocal);

        AdvancedFSOps ops = mock(AdvancedFSOps.class);
        when(ops.doRequiredTopoFilesExist(superConf, topoId)).thenReturn(true);
        when(ops.fileExists(workerArtifacts)).thenReturn(true);
        when(ops.fileExists(workerRoot)).thenReturn(true);

        LocalAssignment la = new LocalAssignment();
        la.set_topology_id(topoId);
        la.set_owner(user);
        ResourceIsolationInterface iso = mock(ResourceIsolationInterface.class);
        MockContainer mc = new MockContainer(ContainerType.LAUNCH, superConf,
                                             "SUPERVISOR", 6628, 8080, la, iso, workerId, topoConf, ops, new StormMetricsRegistry());

        mc.setup();

        //Initial Setup
        verify(ops).forceMkdir(new File(workerRoot, "pids"));
        verify(ops).forceMkdir(new File(workerRoot, "tmp"));
        verify(ops).forceMkdir(new File(workerRoot, "heartbeats"));
        verify(ops).fileExists(workerArtifacts);

        // nothing below the root can be trusted before the root is secured
        InOrder inOrder = inOrder(ops);
        inOrder.verify(ops).restrictWriteToOwner(new File(stormLocal));
        inOrder.verify(ops).forceMkdirTrusted(new File(stormLocal, topoId));
        inOrder.verify(ops).fileExists(workerArtifacts);
        inOrder.verify(ops).atomicWrite(any(), any(), anyString());

        //Log file permissions
        ArgumentCaptor<String> yamlDump = ArgumentCaptor.forClass(String.class);
        verify(ops).atomicWrite(eq(logMetadataFile), eq(new File(stormLocal, topoId)), yamlDump.capture());

        String yamlResult = yamlDump.getValue();
        Yaml yaml = new Yaml();
        Map<String, Object> result = yaml.load(yamlResult);
        assertEquals(workerId, result.get("worker-id"));
        assertEquals(user, result.get(Config.TOPOLOGY_SUBMITTER_USER));
        HashSet<String> allowedUsers = new HashSet<>(topoUsers);
        allowedUsers.addAll(logUsers);
        assertEquals(allowedUsers, new HashSet<>(ObjectReader.getStrings(result.get(DaemonConfig.LOGS_USERS))));

        HashSet<String> allowedGroups = new HashSet<>(topoGroups);
        allowedGroups.addAll(logGroups);
        assertEquals(allowedGroups, new HashSet<>(ObjectReader.getStrings(result.get(DaemonConfig.LOGS_GROUPS))));

        //Save the current user to help with recovery
        verify(ops).dump(workerUserFile, user);

        //Create links to artifacts dir
        verify(ops).createSymlink(new File(workerRoot, "artifacts"), workerArtifacts);

        //Create links to blobs
        verify(ops, never()).createSymlink(new File(workerRoot, "resources"), new File(distRoot, "resources"));
    }

    @Test
    public void testCreateBlobstoreLinks() throws Exception {
        final int port = 8080;
        final String topoId = "test_topology";
        final String workerId = "worker_id";
        final String stormLocal = asAbsPath("tmp", "testing");
        final File workerRoot = asAbsFile(stormLocal, "workers", workerId);
        final File distRoot = asAbsFile(stormLocal, "supervisor", "stormdist", topoId);

        final Map<String, Object> superConf = new HashMap<>();
        superConf.put(Config.STORM_LOCAL_DIR, stormLocal);
        superConf.put(Config.STORM_WORKERS_ARTIFACTS_DIR, stormLocal);

        final Map<String, Object> topoConf = new HashMap<>();
        Map<String, Object> blobInfo = new HashMap<>();
        blobInfo.put("localname", "simple.txt");
        topoConf.put(Config.TOPOLOGY_BLOBSTORE_MAP, Collections.singletonMap("simple", blobInfo));

        AdvancedFSOps ops = mock(AdvancedFSOps.class);
        when(ops.doRequiredTopoFilesExist(superConf, topoId)).thenReturn(true);

        LocalAssignment la = new LocalAssignment();
        la.set_topology_id(topoId);
        ResourceIsolationInterface iso = mock(ResourceIsolationInterface.class);
        MockContainer mc = new MockContainer(ContainerType.LAUNCH, superConf,
                                             "SUPERVISOR", 6628, port, la, iso, workerId, topoConf, ops, new StormMetricsRegistry());

        mc.createBlobstoreLinks();
        verify(ops).createSymlink(new File(workerRoot, "simple.txt"), new File(distRoot, "simple.txt"));

        //a localname that points outside of the worker root must not result in any link
        AdvancedFSOps badOps = mock(AdvancedFSOps.class);
        when(badOps.doRequiredTopoFilesExist(superConf, topoId)).thenReturn(true);
        blobInfo.put("localname", asPath("..", "..", "escaped.txt"));
        MockContainer badMc = new MockContainer(ContainerType.LAUNCH, superConf,
                                                "SUPERVISOR", 6628, port, la, iso, workerId, topoConf, badOps, new StormMetricsRegistry());

        assertThrows(IOException.class, () -> badMc.createBlobstoreLinks());
        verify(badOps, never()).createSymlink(any(File.class), any(File.class));
    }

    @Test
    public void testLogMetadataFailureDoesNotStopRunAsUserSupervisor() throws Exception {
        final String topoId = "test_topology";
        final String stormLocal = asAbsPath("tmp", "testing");
        final Map<String, Object> superConf = new HashMap<>();
        superConf.put(Config.STORM_LOCAL_DIR, stormLocal);
        superConf.put(Config.STORM_WORKERS_ARTIFACTS_DIR, stormLocal);

        AdvancedFSOps ops = mock(AdvancedFSOps.class);
        when(ops.doRequiredTopoFilesExist(superConf, topoId)).thenReturn(true);
        doThrow(new IOException("is a directory")).when(ops).atomicWrite(any(), any(), anyString());

        LocalAssignment la = new LocalAssignment();
        la.set_owner("me");
        la.set_topology_id(topoId);
        MockContainer mc = new MockContainer(ContainerType.LAUNCH, superConf, "SUPERVISOR", 6628, 8080, la,
            mock(ResourceIsolationInterface.class), "worker_id", new HashMap<>(), ops, new StormMetricsRegistry());

        // the supervisor owns the directory, so this is a real problem
        assertThrows(IOException.class, () -> mc.writeLogMetadata("me"));

        // the topology owner owns the directory and must not be able to stop the supervisor
        superConf.put(Config.SUPERVISOR_RUN_WORKER_AS_USER, true);
        mc.writeLogMetadata("me");
        verify(ops, times(2)).atomicWrite(any(), any(), anyString());
    }

    @Test
    public void testSetupRejectsUntrustedArtifactsDirs(@TempDir Path tempDir) throws Exception {
        assumeFalse(Utils.isOnWindows());
        final String topoId = "test_topology";
        Path root = Files.createDirectory(tempDir.resolve("workers-artifacts"));
        Path elsewhere = Files.createDirectory(tempDir.resolve("elsewhere"));
        final Map<String, Object> superConf = new HashMap<>();
        superConf.put(Config.STORM_LOCAL_DIR, tempDir.resolve("local").toString());
        superConf.put(Config.STORM_WORKERS_ARTIFACTS_DIR, root.toString());
        superConf.put(Config.SUPERVISOR_RUN_WORKER_AS_USER, true);

        AdvancedFSOps ops = spy(AdvancedFSOps.make(superConf));
        doReturn(true).when(ops).doRequiredTopoFilesExist(superConf, topoId);
        LocalAssignment la = new LocalAssignment();
        la.set_owner("me");
        la.set_topology_id(topoId);
        MockContainer mc = new MockContainer(ContainerType.LAUNCH, superConf, "SUPERVISOR", 6628, 8080, la,
            mock(ResourceIsolationInterface.class), "worker_id", new HashMap<>(), ops, new StormMetricsRegistry());

        // the topology directory is a link
        Path topologyDir = Files.createSymbolicLink(root.resolve(topoId), elsewhere);
        assertThrows(IOException.class, mc::setup);

        // the port directory is a link
        Files.delete(topologyDir);
        Files.createDirectory(topologyDir);
        Files.createSymbolicLink(topologyDir.resolve("8080"), elsewhere);
        assertThrows(IOException.class, mc::setup);

        verify(ops, never()).atomicWrite(any(), any(), anyString());
        try (Stream<Path> files = Files.list(elsewhere)) {
            assertEquals(0, files.count());
        }
    }

    @Test
    public void testCleanup() throws Exception {
        final int supervisorPort = 6628;
        final int port = 8080;
        final String topoId = "test_topology";
        final String workerId = "worker_id";
        final String user = "me";
        final String stormLocal = asAbsPath("tmp", "testing");
        final File workerArtifacts = asAbsFile(stormLocal, topoId, String.valueOf(port));
        final File logMetadataFile = new File(workerArtifacts, "worker.yaml");
        final File workerUserFile = asAbsFile(stormLocal, "workers-users", workerId);
        final File workerRoot = asAbsFile(stormLocal, "workers", workerId);

        final Map<String, Object> topoConf = new HashMap<>();

        final Map<String, Object> superConf = new HashMap<>();
        superConf.put(Config.STORM_LOCAL_DIR, stormLocal);
        superConf.put(Config.STORM_WORKERS_ARTIFACTS_DIR, stormLocal);

        AdvancedFSOps ops = mock(AdvancedFSOps.class);
        when(ops.doRequiredTopoFilesExist(superConf, topoId)).thenReturn(true);
        when(ops.fileExists(workerArtifacts)).thenReturn(true);
        when(ops.fileExists(workerRoot)).thenReturn(true);

        ResourceIsolationInterface iso = mock(ResourceIsolationInterface.class);
        when(iso.isResourceManaged()).thenReturn(true);

        LocalAssignment la = new LocalAssignment();
        la.set_owner(user);
        la.set_topology_id(topoId);
        MockContainer mc = new MockContainer(ContainerType.LAUNCH, superConf,
                                             "SUPERVISOR", supervisorPort, port, la, iso, workerId, topoConf, ops, new StormMetricsRegistry());

        mc.cleanUp();
        verify(iso).cleanup(user, workerId, port);

        verify(ops).deleteIfExists(eq(new File(workerRoot, "pids")), eq(user), anyString());
        verify(ops).deleteIfExists(eq(new File(workerRoot, "tmp")), eq(user), anyString());
        verify(ops).deleteIfExists(eq(new File(workerRoot, "heartbeats")), eq(user), anyString());
        verify(ops).deleteIfExists(eq(workerRoot), eq(user), anyString());
        verify(ops).deleteIfExists(workerUserFile);
    }

    public static class MockContainer extends Container {

        protected MockContainer(ContainerType type, Map<String, Object> conf, String supervisorId, int supervisorPort,
                                int port, LocalAssignment assignment, ResourceIsolationInterface resourceIsolationManager,
                                String workerId, Map<String, Object> topoConf, AdvancedFSOps ops, StormMetricsRegistry metricsRegistry) throws IOException {
            super(type, conf, supervisorId, supervisorPort, port, assignment, resourceIsolationManager, workerId,
                  topoConf, ops, metricsRegistry, new ContainerMemoryTracker(new StormMetricsRegistry()));
        }

        @Override
        public void launch() throws IOException {
            fail("THIS IS NOT UNDER TEST");
        }

        @Override
        public void relaunch() {
            fail("THIS IS NOT UNDER TEST");
        }

        @Override
        public boolean didMainProcessExit() {
            fail("THIS IS NOT UNDER TEST");
            return false;
        }

        @Override
        public boolean runProfiling(ProfileRequest request, boolean stop) {
            fail("THIS IS NOT UNDER TEST");
            return false;
        }
    }

    public static class MockResourceIsolationManager implements ResourceIsolationInterface {
        public final List<String> killedWorkerIds = new ArrayList<>();
        public final List<String> forceKilledWorkerIds = new ArrayList<>();
        public final List<String> allWorkerIds = new ArrayList<>();

        public final List<CommandRun> profileCmds = new ArrayList<>();
        public final List<CommandRun> workerCmds = new ArrayList<>();

        @Override
        public void prepare(Map<String, Object> conf) throws IOException {
            fail("THIS IS NOT UNDER TEST");
        }

        @Override
        public void reserveResourcesForWorker(String workerId, Integer workerMemory, Integer workerCpu, String numaId) {
            fail("THIS IS NOT UNDER TEST");
        }

        @Override
        public void launchWorkerProcess(String user, String topologyId, Map<String, Object> topoConf,
                                        int port, String workerId, List<String> command,
                                        Map<String, String> env, String logPrefix,
                                        ExitCodeCallback processExitCallback, File targetDir) {
            workerCmds.add(new CommandRun(command, env, targetDir));
        }

        @Override
        public long getMemoryUsage(String user, String workerId, int port) {
            fail("THIS IS NOT UNDER TEST");
            return 0;
        }

        @Override
        public long getSystemFreeMemoryMb() {
            fail("THIS IS NOT UNDER TEST");
            return 0;
        }

        @Override
        public void kill(String user, String workerId) {
            killedWorkerIds.add(workerId);
        }

        @Override
        public void forceKill(String user, String workerId) {
            forceKilledWorkerIds.add(workerId);
        }

        @Override
        public boolean areAllProcessesDead(String user, String workerId) {
            fail("THIS IS NOT UNDER TEST");
            return false;
        }

        @Override
        public boolean runProfilingCommand(String user, String workerId, List<String> command, Map<String, String> env, String logPrefix, File targetDir) {
            profileCmds.add(new CommandRun(command, env, targetDir));
            return true;
        }

        @Override
        public void cleanup(String user, String workerId, int port) {
            //NO OP
        }

        @Override
        public boolean isResourceManaged() {
            return false;
        }
    }
}
