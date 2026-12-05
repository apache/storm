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

package org.apache.storm.hooks;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.storm.hooks.info.SpoutFailInfo;
import org.junit.jupiter.api.Test;

public class TimeoutLoggingHookTest {

    @Test
    public void testLogsTimedOutMessageIdAndRootId() {
        Object kafkaLikeId = new Object() {
            @Override
            public String toString() {
                return "{topic-partition=pages-3, offset=42}";
            }
        };

        List<String> lines = linesLoggedFor(
            timedOut("https://example.org/a?b=c", 7L),
            timedOut(kafkaLikeId, -8L));

        assertEquals(List.of(
            "Timed out: https://example.org/a?b=c (root id 7)",
            "Timed out: {topic-partition=pages-3, offset=42} (root id -8)"), lines);
    }

    @Test
    public void testIgnoresFailsAndMissingReason() {
        List<String> lines = linesLoggedFor(
            new SpoutFailInfo("failed-by-a-bolt", 1, null, SpoutFailInfo.Reason.FAIL, 7L),
            new SpoutFailInfo("no-reason", 1, null));

        assertEquals(List.of(), lines);
    }

    @Test
    public void testEscapesControlCharacters() {
        List<String> lines = linesLoggedFor(
            timedOut("a\nb\r\tc\u0000d\u0085e\u2028f\u2029g", 7L),
            timedOut("caffè C:\\dir 日本", 8L));

        assertEquals(List.of(
            "Timed out: a\\u000ab\\u000d\\u0009c\\u0000d\\u0085e\\u2028f\\u2029g (root id 7)",
            "Timed out: caffè C:\\dir 日本 (root id 8)"), lines);
    }

    @Test
    public void testBrokenToString() {
        List<String> lines = linesLoggedFor(
            timedOut(new ThrowingId(new IOException("no text")), 6L),
            timedOut(new ThrowingId(new IllegalStateException("no text")), 7L),
            timedOut(new ThrowingId(new StackOverflowError()), 8L),
            timedOut(new NullId(), 9L));

        assertEquals(List.of(
            "Timed out: <toString() of " + ThrowingId.class.getName() + " failed> (root id 6)",
            "Timed out: <toString() of " + ThrowingId.class.getName() + " failed> (root id 7)",
            "Timed out: <toString() of " + ThrowingId.class.getName() + " failed> (root id 8)",
            "Timed out: <toString() of " + NullId.class.getName() + " failed> (root id 9)"), lines);
    }

    @Test
    public void testOutOfMemoryIsNotSwallowed() {
        assertThrows(OutOfMemoryError.class,
            () -> linesLoggedFor(timedOut(new ThrowingId(new OutOfMemoryError()), 7L)));
    }

    @Test
    public void testNoToStringWhenInfoIsDisabled() {
        AtomicInteger calls = new AtomicInteger();
        Object countingId = new Object() {
            @Override
            public String toString() {
                calls.incrementAndGet();
                return "counted";
            }
        };

        List<String> lines = linesLoggedWithLoggerAt(Level.WARN, timedOut(countingId, 7L));

        assertEquals(List.of(), lines);
        assertEquals(0, calls.get());
    }

    private static SpoutFailInfo timedOut(Object messageId, long rootId) {
        return new SpoutFailInfo(messageId, 1, null, SpoutFailInfo.Reason.TIMEOUT, rootId);
    }

    private static List<String> linesLoggedFor(SpoutFailInfo... infos) {
        return linesLoggedWithLoggerAt(Level.INFO, infos);
    }

    private static List<String> linesLoggedWithLoggerAt(Level level, SpoutFailInfo... infos) {
        List<String> lines = new ArrayList<>();
        String loggerName = TimeoutLoggingHook.class.getName();
        LoggerContext logContext = LoggerContext.getContext(false);
        LoggerConfig loggerConfig = new LoggerConfig(loggerName, level, false);
        Appender appender = new AbstractAppender("lines", null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(LogEvent event) {
                lines.add(event.getMessage().getFormattedMessage());
            }
        };
        appender.start();
        loggerConfig.addAppender(appender, null, null);
        logContext.getConfiguration().addLogger(loggerName, loggerConfig);
        logContext.updateLoggers();
        try {
            TimeoutLoggingHook hook = new TimeoutLoggingHook();
            for (SpoutFailInfo info : infos) {
                hook.spoutFail(info);
            }
        } finally {
            logContext.getConfiguration().removeLogger(loggerName);
            logContext.updateLoggers();
            appender.stop();
        }
        return lines;
    }

    private static class ThrowingId {
        private final Throwable failure;

        ThrowingId(Throwable failure) {
            this.failure = failure;
        }

        @Override
        public String toString() {
            throw sneakyThrow(failure);
        }

        // Throws a checked exception without declaring it, as Kotlin or Scala code can.
        @SuppressWarnings("unchecked")
        private static <T extends Throwable> RuntimeException sneakyThrow(Throwable t) throws T {
            throw (T) t;
        }
    }

    private static class NullId {
        @Override
        public String toString() {
            return null;
        }
    }
}
