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

package org.apache.storm.messaging;

import com.codahale.metrics.Gauge;
import com.codahale.metrics.Metric;
import com.esotericsoftware.kryo.KryoException;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.storm.Config;
import org.apache.storm.daemon.worker.WorkerState;
import org.apache.storm.metric.api.IMetric;
import org.apache.storm.metric.api.IMetricsRegistrant;
import org.apache.storm.serialization.KryoTupleDeserializer;
import org.apache.storm.task.GeneralTopologyContext;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.tracing.TupleTracer;
import org.apache.storm.tuple.AddressedTuple;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.utils.ObjectReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A class that is called when a TaskMessage arrives.
 */
public class DeserializingConnectionCallback implements IConnectionCallback, IMetric, IMetricsRegistrant {
    private static final Logger LOG = LoggerFactory
            .getLogger(DeserializingConnectionCallback.class);

    // A tuple that cannot be decoded is dropped instead of killing the worker; anything outside
    // this set keeps
    // the fatal handling in StormServerHandler. TupleDeserializationException is thrown by
    // KryoTupleDeserializer
    // for unknown task or stream ids.
    private static final Set<Class<?>> TOLERATED_DESERIALIZATION_FAILURES = new HashSet<>(Arrays
            .asList(
            IOException.class,
            KryoException.class,
            IllegalArgumentException.class,
            NegativeArraySizeException.class,
            ClassCastException.class,
            ArrayIndexOutOfBoundsException.class,
            BufferUnderflowException.class,
            ClassNotFoundException.class));

    // Rate limits for drop logging; see recv().
    private static final int INDIVIDUAL_DROP_LOG_LIMIT = 10;
    private static final int DROP_LOG_SUMMARY_INTERVAL = 100;
    private static final long CONSECUTIVE_DROP_WARN_THRESHOLD = 1000L;

    private final WorkerState.ILocalTransferCallback cb;
    private final Map<String, Object> conf;
    private final GeneralTopologyContext context;
    private final TupleTracer tracer;

    private ThreadLocal<KryoTupleDeserializer> des =
            new ThreadLocal<KryoTupleDeserializer>() {
                @Override
                protected KryoTupleDeserializer initialValue() {
                    return new KryoTupleDeserializer(conf, context, tracer);
                }
            };

    private final boolean strictMode;

    // Track serialized size of messages.
    private final boolean sizeMetricsEnabled;
    private final ConcurrentHashMap<String, AtomicLong> byteCounts = new ConcurrentHashMap<>();
    private final AtomicLong deserializationFailures = new AtomicLong(0L);
    private final AtomicBoolean deserializationFailuresRegistered = new AtomicBoolean(false);
    private final Set<String> registeredByteCountKeys = ConcurrentHashMap.newKeySet();
    private final Set<Metric> registeredMetrics = ConcurrentHashMap.newKeySet();
    private volatile TopologyContext topologyContext;
    private volatile boolean closed = false;

    // Log-limit counters are separate from the deserializationFailures metric: metric reads
    // reset that counter, which would restart the limits.
    private final AtomicLong totalDropCount = new AtomicLong(0L);
    private final AtomicLong consecutiveDropCount = new AtomicLong(0L);

    public DeserializingConnectionCallback(final Map<String, Object> conf,
            final GeneralTopologyContext context,
                                           WorkerState.ILocalTransferCallback callback) {
        this(conf, context, null, callback);
    }

    public DeserializingConnectionCallback(final Map<String, Object> conf, final GeneralTopologyContext context,
                                           final TupleTracer tracer, WorkerState.ILocalTransferCallback callback) {
        this.conf = conf;
        this.context = context;
        this.tracer = tracer;
        cb = callback;
        sizeMetricsEnabled = ObjectReader.getBoolean(conf
                .get(Config.TOPOLOGY_SERIALIZED_MESSAGE_SIZE_METRICS), false);
        strictMode = ObjectReader.getBoolean(conf
                .get(Config.TOPOLOGY_TUPLE_DESERIALIZATION_STRICT_ENABLE), false);

    }

    // Package-private for testing.
    void setDeserializer(KryoTupleDeserializer replacement) {
        this.des = ThreadLocal.withInitial(() -> replacement);
    }

    @Override
    public void recv(List<TaskMessage> batch) {
        KryoTupleDeserializer des = this.des.get();
        ArrayList<AddressedTuple> ret = new ArrayList<>(batch.size());
        for (TaskMessage message : batch) {
            Tuple tuple;
            byte[] payload = message.message();
            try {
                tuple = des.deserialize(payload);
            } catch (Exception e) {
                if (strictMode) {
                    int size = payload == null ? -1 : payload.length;
                    throw new FatalDeserializationException("Failed to deserialize a message of "
                            + size
                            + " bytes destined for task " + message.task(), e);
                }
                if (!isToleratedDeserializationFailure(e)) {
                    throw e;
                }
                deserializationFailures.incrementAndGet();
                long totalDrops = totalDropCount.incrementAndGet();
                if (totalDrops <= INDIVIDUAL_DROP_LOG_LIMIT) {
                    LOG.error("Failed to deserialize a message of {} bytes destined for task {}, "
                            + "dropping it",
                            message.message().length, message.task(), e);
                } else if ((totalDrops - INDIVIDUAL_DROP_LOG_LIMIT)
                        % DROP_LOG_SUMMARY_INTERVAL == 0) {
                    LOG.error("Dropped {} further messages that failed to deserialize "
                            + "since the last summary. Total Drop Count= {}",
                            DROP_LOG_SUMMARY_INTERVAL, totalDrops, e);
                }
                long consecutiveDrops = consecutiveDropCount.incrementAndGet();
                if (consecutiveDrops == CONSECUTIVE_DROP_WARN_THRESHOLD) {
                    LOG.warn("{} consecutive messages have failed to deserialize, which usually "
                            + "means a class is missing from the worker classpath",
                            consecutiveDrops, e);
                }
                continue;
            }
            AddressedTuple addrTuple = new AddressedTuple(message.task(), tuple);
            updateMetrics(tuple.getSourceTask(), message);
            ret.add(addrTuple);
            if (consecutiveDropCount.get() != 0L) {
                consecutiveDropCount.set(0L);
            }
        }
        cb.transfer(ret);
    }

    private static boolean isToleratedDeserializationFailure(Exception e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            for (Class<?> klass : TOLERATED_DESERIALIZATION_FAILURES) {
                if (klass.isInstance(t)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Returns serialized byte count traffic metrics.
     *
     * @return Map of metric counts, or null if disabled
     */
    @Override
    public Object getValueAndReset() {
        if (!sizeMetricsEnabled) {
            return null;
        }
        HashMap<String, Long> outMap = new HashMap<>();
        for (Map.Entry<String, AtomicLong> ent : byteCounts.entrySet()) {
            AtomicLong count = ent.getValue();
            if (count.get() > 0) {
                outMap.put(ent.getKey(), count.getAndSet(0L));
            }
        }
        return outMap;
    }

    /**
     * Returns the number of messages dropped because deserialization failed.
     */
    public long getDeserializationFailures() {
        return deserializationFailures.get();
    }

    /**
     * Returns the number of messages dropped because deserialization failed since the last call,
     * and resets the count.
     */
    public long getAndResetDeserializationFailures() {
        return deserializationFailures.getAndSet(0L);
    }

    @Override
    public void registerMetrics(TopologyContext topoContext, Map<String, Object> topoConf) {
        if (closed || topoContext == null) {
            return;
        }
        if (deserializationFailuresRegistered.compareAndSet(false, true)) {
            Gauge<Long> gauge = topoContext.registerGauge(
                    "__recv-iconnection-deserializationFailures",
                    this::getDeserializationFailures);
            if (gauge != null) {
                registeredMetrics.add(gauge);
            }
        }
        if (sizeMetricsEnabled) {
            this.topologyContext = topoContext;
            for (Map.Entry<String, AtomicLong> entry : byteCounts.entrySet()) {
                registerMessageBytesGaugeIfNeeded(entry.getKey(), entry.getValue());
            }
        }
    }

    public void close() {
        closed = true;
        topologyContext = null;
    }

    public Set<Metric> getRegisteredMetrics() {
        return Collections.unmodifiableSet(new HashSet<>(registeredMetrics));
    }

    private void registerMessageBytesGaugeIfNeeded(String key, AtomicLong count) {
        TopologyContext ctx = this.topologyContext;
        if (!closed && ctx != null && registeredByteCountKeys.add(key)) {
            Gauge<Long> gauge = ctx.registerGauge("__recv-iconnection-messageBytes-" + key,
                    count::get);
            if (gauge != null) {
                registeredMetrics.add(gauge);
            }
        }
    }

    /**
     * Update serialized byte counts for each message.
     *
     * @param sourceTaskId source task
     * @param message      serialized message
     */
    protected void updateMetrics(int sourceTaskId, TaskMessage message) {
        if (sizeMetricsEnabled) {
            int dest = message.task();
            int len = message.message().length;
            String key = Integer.toString(sourceTaskId) + "-" + Integer.toString(dest);
            AtomicLong count = byteCounts.computeIfAbsent(key, k -> new AtomicLong(0L));
            count.addAndGet(len);
            registerMessageBytesGaugeIfNeeded(key, count);
        }
    }

}
