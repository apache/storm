/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.storm.messaging.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.codahale.metrics.Gauge;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.storm.Config;
import org.apache.storm.Constants;
import org.apache.storm.daemon.metrics.BuiltinMetricsUtil;
import org.apache.storm.daemon.worker.WorkerState;
import org.apache.storm.messaging.DeserializingConnectionCallback;
import org.apache.storm.messaging.TaskMessage;
import org.apache.storm.metrics2.StormMetricRegistry;
import org.apache.storm.task.GeneralTopologyContext;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.TopologyBuilder;
import org.apache.storm.utils.Utils;
import org.junit.jupiter.api.Test;

public class ServerTest {

    private static TopologyContext mockTopologyContext(StormMetricRegistry metricRegistry) {
        TopologyContext context = mock(TopologyContext.class);
        when(context.getStormId()).thenReturn("test-topology-1");
        when(context.getThisComponentId()).thenReturn(Constants.SYSTEM_COMPONENT_ID);
        when(context.getThisTaskId()).thenReturn((int) Constants.SYSTEM_TASK_ID);
        when(context.getThisWorkerPort()).thenReturn(6700);
        when(context.registerGauge(anyString(), any())).thenAnswer(invocation -> {
            String name = invocation.getArgument(0);
            Gauge<?> gauge = invocation.getArgument(1);
            return metricRegistry.gauge(name, gauge, context);
        });
        return context;
    }

    private static GeneralTopologyContext mockGeneralTopologyContext() {
        GeneralTopologyContext context = mock(GeneralTopologyContext.class);
        when(context.getRawTopology()).thenReturn(new TopologyBuilder().createTopology());
        return context;
    }

    @Test
    public void testDeserializationFailuresGaugeDoesNotResetOnRead() {
        StormMetricRegistry metricRegistry = new StormMetricRegistry();
        TopologyContext topologyContext = mockTopologyContext(metricRegistry);
        Map<String, Object> conf = Utils.readStormConfig();
        DeserializingConnectionCallback realCb = new DeserializingConnectionCallback(
                conf, mockGeneralTopologyContext(),
                mock(WorkerState.ILocalTransferCallback.class));

        Server server = new Server(conf, 0, realCb, null, metricRegistry);
        try {
            BuiltinMetricsUtil.registerIconnectionServerMetric(server, conf, topologyContext);
            // Calling again should not fail with duplicate metric registration
            BuiltinMetricsUtil.registerIconnectionServerMetric(server, conf, topologyContext);

            // Trigger a deserialization failure (invalid kryo payload)
            realCb.recv(Collections.singletonList(new TaskMessage(1, new byte[] {1, 2, 3})));

            Map<String, Gauge> gauges = metricRegistry.getTaskGauges((int) Constants.SYSTEM_TASK_ID);
            Gauge<?> failureGauge = gauges.get("__recv-iconnection-deserializationFailures");
            assertNotNull(failureGauge);
            assertEquals(1L, failureGauge.getValue());
            // Independent second read must not reset the counter
            assertEquals(1L, failureGauge.getValue());
        } finally {
            server.close();
        }
    }

    @Test
    public void testEnqueuedMetricsForMultipleRemoteWorkers() throws Exception {
        StormMetricRegistry metricRegistry = new StormMetricRegistry();
        TopologyContext topologyContext = mockTopologyContext(metricRegistry);
        Map<String, Object> conf = Utils.readStormConfig();
        Server server = new Server(conf, 0, msgs -> { }, null, metricRegistry);
        try {
            // Message received before registerMetrics is called
            List<TaskMessage> oneMsg = Collections.singletonList(new TaskMessage(1, new byte[] {1}));
            server.received(oneMsg, "/127.0.0.1:49952", null);

            BuiltinMetricsUtil.registerIconnectionServerMetric(server, conf, topologyContext);

            // Additional messages from same remote and a second remote
            List<TaskMessage> twoMsgs = Arrays.asList(
                    new TaskMessage(1, new byte[] {2}),
                    new TaskMessage(2, new byte[] {3}));
            server.received(twoMsgs, "/127.0.0.1:49952", null);
            server.received(twoMsgs, "/127.0.0.2:50001", null);

            Map<String, Gauge> gauges = metricRegistry.getTaskGauges((int) Constants.SYSTEM_TASK_ID);
            Gauge<?> g1 = gauges.get("__recv-iconnection-enqueued-127.0.0.1:49952");
            Gauge<?> g2 = gauges.get("__recv-iconnection-enqueued-127.0.0.2:50001");
            assertNotNull(g1);
            assertNotNull(g2);

            assertEquals(3L, g1.getValue());
            assertEquals(2L, g2.getValue());
            // Independent reads must not reset counters
            assertEquals(3L, g1.getValue());
            assertEquals(2L, g2.getValue());
        } finally {
            server.close();
        }
    }

    @Test
    public void testMessageBytesOptionalMetricsAndCleanup() throws Exception {
        StormMetricRegistry metricRegistry = new StormMetricRegistry();
        TopologyContext topologyContext = mockTopologyContext(metricRegistry);
        Map<String, Object> conf = new HashMap<>(Utils.readStormConfig());
        conf.put(Config.TOPOLOGY_SERIALIZED_MESSAGE_SIZE_METRICS, Boolean.TRUE);

        topologyContext.registerGauge("unrelated-gauge", () -> 42L);

        TestableDeserializingCallback cb = new TestableDeserializingCallback(conf);
        Server server = new Server(conf, 0, cb, null, metricRegistry);
        try {
            server.received(Collections.singletonList(new TaskMessage(1, new byte[] {1})),
                    "/127.0.0.1:49952", null);
            BuiltinMetricsUtil.registerIconnectionServerMetric(server, conf, topologyContext);

            cb.record(10, new TaskMessage(20, new byte[12]));
            cb.record(10, new TaskMessage(20, new byte[8]));
            cb.record(11, new TaskMessage(21, new byte[5]));

            Map<String, Gauge> gauges = metricRegistry.getTaskGauges((int) Constants.SYSTEM_TASK_ID);
            Gauge<?> bytes10To20 = gauges.get("__recv-iconnection-messageBytes-10-20");
            Gauge<?> bytes11To21 = gauges.get("__recv-iconnection-messageBytes-11-21");
            assertNotNull(bytes10To20);
            assertNotNull(bytes11To21);
            assertNotNull(gauges.get("__recv-iconnection-enqueued-127.0.0.1:49952"));
            assertNotNull(gauges.get("__recv-iconnection-deserializationFailures"));
            assertNotNull(gauges.get("unrelated-gauge"));
            assertEquals(20L, bytes10To20.getValue());
            assertEquals(5L, bytes11To21.getValue());
            // Independent read must not reset
            assertEquals(20L, bytes10To20.getValue());
            assertFalse(metricRegistry.getRegistry().getGauges().isEmpty());
        } finally {
            server.close();
        }

        // Server and callback gauges must be deregistered from both MetricRegistry and
        // getTaskGauges(), while unrelated gauges remain registered.
        Map<String, Gauge> remainingTaskGauges =
                metricRegistry.getTaskGauges((int) Constants.SYSTEM_TASK_ID);
        assertFalse(remainingTaskGauges.containsKey("__recv-iconnection-enqueued-127.0.0.1:49952"));
        assertFalse(remainingTaskGauges.containsKey("__recv-iconnection-deserializationFailures"));
        assertFalse(remainingTaskGauges.containsKey("__recv-iconnection-messageBytes-10-20"));
        assertFalse(remainingTaskGauges.containsKey("__recv-iconnection-messageBytes-11-21"));
        assertTrue(remainingTaskGauges.containsKey("unrelated-gauge"));
        assertEquals(42L, remainingTaskGauges.get("unrelated-gauge").getValue());
        assertEquals(1, metricRegistry.getRegistry().getGauges().size());

        // A closed server must not continue registering metrics
        BuiltinMetricsUtil.registerIconnectionServerMetric(server, conf, topologyContext);
        cb.record(12, new TaskMessage(22, new byte[4]));
        assertEquals(1, metricRegistry.getTaskGauges((int) Constants.SYSTEM_TASK_ID).size());
        assertEquals(1, metricRegistry.getRegistry().getGauges().size());
    }

    private static class TestableDeserializingCallback extends DeserializingConnectionCallback {
        TestableDeserializingCallback(Map<String, Object> conf) {
            super(conf, mockGeneralTopologyContext(),
                    mock(WorkerState.ILocalTransferCallback.class));
        }

        void record(int sourceTaskId, TaskMessage message) {
            updateMetrics(sourceTaskId, message);
        }
    }
}
