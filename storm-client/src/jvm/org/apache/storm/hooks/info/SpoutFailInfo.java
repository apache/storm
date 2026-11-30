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

package org.apache.storm.hooks.info;

import java.util.List;
import org.apache.storm.hooks.ITaskHook;
import org.apache.storm.task.TopologyContext;

public class SpoutFailInfo {
    public Object messageId;
    public int spoutTaskId;
    public Long failLatencyMs; // null if it wasn't sampled
    /** Why the tuple tree failed. Null if this info was created without a reason. */
    public Reason reason;
    /** The root id of the failed tuple tree. Zero if this info was created without one. */
    public long rootId;

    public SpoutFailInfo(Object messageId, int spoutTaskId, Long failLatencyMs) {
        this(messageId, spoutTaskId, failLatencyMs, null, 0);
    }

    /**
     * Creates the info of a failed tuple tree with its reason and root id.
     */
    public SpoutFailInfo(Object messageId, int spoutTaskId, Long failLatencyMs, Reason reason,
            long rootId) {
        this.messageId = messageId;
        this.spoutTaskId = spoutTaskId;
        this.failLatencyMs = failLatencyMs;
        this.reason = reason;
        this.rootId = rootId;
    }

    public void applyOn(TopologyContext topologyContext) {
        List<ITaskHook> hooks = topologyContext.getHooks();
        for (int i = 0; i < hooks.size(); i++) {
            hooks.get(i).spoutFail(this);
        }
    }

    /**
     * Why a spout tuple tree failed.
     */
    public enum Reason {
        /** The tuple tree timed out (see {@code topology.message.timeout.secs}). */
        TIMEOUT,
        /** A bolt failed a tuple of the tree. */
        FAIL
    }
}
