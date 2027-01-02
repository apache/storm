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

package org.apache.storm.stats;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import org.apache.storm.daemon.Task;
import org.apache.storm.metrics2.TaskMetrics;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class BoltExecutorStatsTest {

    private final TaskMetrics taskMetrics = mock(TaskMetrics.class);
    private final Task task = mock(Task.class);
    private BoltExecutorStats stats;

    @AfterEach
    void cleanup() {
        stats.cleanupStats();
    }

    @Test
    void capacityIsUpdatedAtMostOncePerInterval() {
        createStats(10);

        execute(5);
        execute(5);
        execute(14);
        verify(taskMetrics, times(1)).setCapacity(anyDouble());

        execute(15);
        verify(taskMetrics, times(2)).setCapacity(anyDouble());

        // the counts must still include every tuple
        Map<String, Map<List<String>, Long>> executed = stats.getExecuted().getTimeCounts();
        assertEquals(4L, executed.get(":all-time").get(List.of("spout", "default")));
    }

    @Test
    void capacityIsUpdatedOnEverySampledTupleWhenIntervalIsZero() {
        createStats(0);

        execute(5);
        execute(5);
        execute(5);
        verify(taskMetrics, times(3)).setCapacity(anyDouble());
    }

    private void createStats(int capacityUpdateIntervalSecs) {
        stats = new BoltExecutorStats(1, 20, capacityUpdateIntervalSecs);
        when(task.getTaskMetrics()).thenReturn(taskMetrics);
    }

    private void execute(long workerUptimeSecs) {
        stats.boltExecuteTuple("spout", "default", 10, workerUptimeSecs, task);
    }
}
