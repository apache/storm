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
import java.util.function.Consumer;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.storm.hooks.info.SpoutFailInfo;
import org.apache.storm.utils.Time;
import org.apache.storm.utils.Time.SimulatedTime;
import org.junit.jupiter.api.Test;

public class TimeoutLoggingHookTest {
    private static final int TASK = 1;

    @Test
    public void testLogsTimedOutMessageIdRootIdAndTask() {
        Object kafkaLikeId = new Object() {
            @Override
            public String toString() {
                return "{topic-partition=pages-3, offset=42}";
            }
        };

        List<String> lines = linesLoggedFor(
            timedOut("https://example.org/a?b=c", 7L),
            new SpoutFailInfo(kafkaLikeId, 5, null, SpoutFailInfo.Reason.TIMEOUT, -8L));

        assertEquals(List.of(
            "Timed out: https://example.org/a?b=c (root id 7, task 1)",
            "Timed out: {topic-partition=pages-3, offset=42} (root id -8, task 5)"), lines);
    }

    @Test
    public void testIgnoresFailsAndMissingReason() {
        List<String> lines = linesLoggedFor(
            new SpoutFailInfo("failed-by-a-bolt", 1, null, SpoutFailInfo.Reason.FAIL, 7L),
            new SpoutFailInfo("no-reason", 1, null));

        assertEquals(List.of(), lines);
    }

    @Test
    public void testLogsTenIdsPerWindowAndCountsTheRest() {
        AtomicInteger toStringCalls = new AtomicInteger();
        List<String> lines;
        try (SimulatedTime ignored = new SimulatedTime()) {
            lines = linesLoggedWithLoggerAt(Level.INFO, hook -> {
                Time.advanceTimeNanos(1); // the first window starts at the first timeout
                for (int i = 0; i < 13; i++) {
                    hook.spoutFail(timedOut(new CountingId("first-" + i, toStringCalls), i));
                }
                Time.advanceTimeNanos(TimeoutLoggingHook.WINDOW_NANOS - 1);
                hook.spoutFail(timedOut(new CountingId("first-13", toStringCalls), 13L));
                Time.advanceTimeNanos(1);
                for (int i = 0; i < 12; i++) {
                    hook.spoutFail(timedOut(new CountingId("second-" + i, toStringCalls), i));
                }
                Time.advanceTimeNanos(TimeoutLoggingHook.WINDOW_NANOS);
                hook.spoutFail(timedOut(new CountingId("third-0", toStringCalls), 0L));
            });
        }

        String notice = "Timed out: more than 10 in one second on task 1, the rest are not logged";
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            expected.add(line("first-" + i, i));
        }
        expected.add(notice);
        expected.add("Timed out: 4 more on task 1 were not logged");
        for (int i = 0; i < 10; i++) {
            expected.add(line("second-" + i, i));
        }
        expected.add(notice);
        expected.add("Timed out: 2 more on task 1 were not logged");
        expected.add(line("third-0", 0L));
        assertEquals(expected, lines);
        assertEquals(21, toStringCalls.get());
    }

    @Test
    public void testEscapesMessageId() {
        List<String> lines = linesLoggedFor(
            timedOut("a\nb\r\tc\u0000d\u0085e\u2028f\u2029g", 7L),
            timedOut("caffè C:\\dir 日本", 8L),
            timedOut("\\u000a", 9L),
            timedOut("a\u202Eb\u200Dc", 10L),
            timedOut("a\uDB40\uDC01b", 11L)); // U+E0001 LANGUAGE TAG

        assertEquals(List.of(
            line("a\\u000ab\\u000d\\u0009c\\u0000d\\u0085e\\u2028f\\u2029g", 7L),
            line("caffè C:\\\\dir 日本", 8L),
            line("\\\\u000a", 9L),
            line("a\\u202eb\\u200dc", 10L),
            line("a\\udb40\\udc01b", 11L)), lines);
    }

    @Test
    public void testCutsLongIds() {
        int max = TimeoutLoggingHook.MAX_ID_LENGTH;
        List<String> lines = linesLoggedFor(
            timedOut("a".repeat(max), 7L),
            timedOut("a".repeat(max + 1), 8L),
            timedOut("a".repeat(max - 4) + "\nbbbb", 9L),
            timedOut("a".repeat(max - 4) + "\uD83D\uDE00bbbb", 10L)); // U+1F600

        assertEquals(List.of(
            line("a".repeat(max), 7L),
            line("a".repeat(max - 3) + "...", 8L),
            line("a".repeat(max - 4) + "...", 9L),
            line("a".repeat(max - 4) + "...", 10L)), lines);
    }

    @Test
    public void testBrokenToString() {
        List<String> lines = linesLoggedFor(
            timedOut(new ThrowingId(new IOException("no text")), 6L),
            timedOut(new ThrowingId(new IllegalStateException("no text")), 7L),
            timedOut(new ThrowingId(new StackOverflowError()), 8L),
            timedOut(new NullId(), 9L));

        String throwingId = "<toString() of " + ThrowingId.class.getName() + " failed>";
        assertEquals(List.of(
            line(throwingId, 6L),
            line(throwingId, 7L),
            line(throwingId, 8L),
            line("<toString() of " + NullId.class.getName() + " failed>", 9L)), lines);
    }

    @Test
    public void testVirtualMachineErrorsAreNotSwallowed() {
        assertThrows(OutOfMemoryError.class,
            () -> linesLoggedFor(timedOut(new ThrowingId(new OutOfMemoryError()), 7L)));
        assertThrows(InternalError.class,
            () -> linesLoggedFor(timedOut(new ThrowingId(new InternalError()), 8L)));
    }

    @Test
    public void testNoToStringWhenInfoIsDisabled() {
        AtomicInteger calls = new AtomicInteger();

        List<String> lines = linesLoggedWithLoggerAt(Level.WARN,
            hook -> hook.spoutFail(timedOut(new CountingId("counted", calls), 7L)));

        assertEquals(List.of(), lines);
        assertEquals(0, calls.get());
    }

    private static SpoutFailInfo timedOut(Object messageId, long rootId) {
        return new SpoutFailInfo(messageId, TASK, null, SpoutFailInfo.Reason.TIMEOUT, rootId);
    }

    private static String line(String id, long rootId) {
        return "Timed out: " + id + " (root id " + rootId + ", task " + TASK + ")";
    }

    private static List<String> linesLoggedFor(SpoutFailInfo... infos) {
        return linesLoggedWithLoggerAt(Level.INFO, hook -> {
            for (SpoutFailInfo info : infos) {
                hook.spoutFail(info);
            }
        });
    }

    private static List<String> linesLoggedWithLoggerAt(Level level,
                                                        Consumer<TimeoutLoggingHook> action) {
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
            action.accept(new TimeoutLoggingHook());
        } finally {
            logContext.getConfiguration().removeLogger(loggerName);
            logContext.updateLoggers();
            appender.stop();
        }
        return lines;
    }

    private static class CountingId {
        private final String text;
        private final AtomicInteger calls;

        CountingId(String text, AtomicInteger calls) {
            this.text = text;
            this.calls = calls;
        }

        @Override
        public String toString() {
            calls.incrementAndGet();
            return text;
        }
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
