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

import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import org.apache.storm.hooks.info.SpoutFailInfo;
import org.apache.storm.utils.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logs message id, root id and task id of timed-out spout tuple trees at INFO.
 *
 * <p>Logs at most {@value #MAX_IDS_PER_WINDOW} message ids in a one-second window, which starts
 * at a timeout. Past that, one line says that the rest are not logged. Their count is logged at
 * the next timeout after that window, if one comes. The counters are per instance: Storm creates
 * one instance per task for a hook listed in {@code topology.auto.task.hooks}.
 *
 * <p>Line breaks, control and format characters and backslashes in the id are escaped. An id that
 * takes more than {@value #MAX_ID_LENGTH} characters once escaped is cut and ends in {@code ...}.
 */
public class TimeoutLoggingHook extends BaseTaskHook {
    static final long WINDOW_NANOS = TimeUnit.SECONDS.toNanos(1);
    static final int MAX_ID_LENGTH = 2048;
    private static final int MAX_IDS_PER_WINDOW = 10;
    private static final String CUT_MARK = "...";
    private static final Logger LOG = LoggerFactory.getLogger(TimeoutLoggingHook.class);
    private static final HexFormat HEX = HexFormat.of();

    // Plain fields: spoutFail runs on the task's executor thread only.
    private long windowStartNanos = Time.nanoTime() - WINDOW_NANOS;
    private int idsInWindow;
    private long notLogged;

    @Override
    public void spoutFail(SpoutFailInfo info) {
        if (info.reason != SpoutFailInfo.Reason.TIMEOUT || !LOG.isInfoEnabled()) {
            return;
        }
        long now = Time.nanoTime();
        if (now - windowStartNanos >= WINDOW_NANOS) {
            windowStartNanos = now;
            idsInWindow = 0;
            if (notLogged > 0) {
                LOG.info("Timed out: {} more on task {} were not logged",
                    notLogged, info.spoutTaskId);
                notLogged = 0;
            }
        }
        if (idsInWindow < MAX_IDS_PER_WINDOW) {
            idsInWindow++;
            LOG.info("Timed out: {} (root id {}, task {})",
                textOf(info.messageId), info.rootId, info.spoutTaskId);
            return;
        }
        if (notLogged == 0) {
            LOG.info("Timed out: more than {} in one second on task {}, the rest are not logged",
                MAX_IDS_PER_WINDOW, info.spoutTaskId);
        }
        notLogged++;
    }

    private static String textOf(Object messageId) {
        String text;
        try {
            text = String.valueOf(messageId);
        } catch (Throwable t) {
            if (t instanceof VirtualMachineError vmError && !(t instanceof StackOverflowError)) {
                throw vmError;
            }
            // user code, must not kill the worker
            text = null;
        }
        if (text == null) {
            text = "<toString() of " + messageId.getClass().getName() + " failed>";
        }
        return escapeAndCut(text);
    }

    /**
     * Escapes the text one code point at a time and cuts it between code points, so the result
     * holds only whole characters and whole escape sequences.
     */
    private static String escapeAndCut(String text) {
        StringBuilder out = new StringBuilder(Math.min(text.length(), MAX_ID_LENGTH) + 16);
        int lengthWithRoomForMark = 0;
        int i = 0;
        while (i < text.length()) {
            int codePoint = text.codePointAt(i);
            int next = i + Character.charCount(codePoint);
            if (codePoint == '\\') {
                out.append("\\\\");
            } else if (needsEscape(codePoint)) {
                for (int j = i; j < next; j++) {
                    out.append("\\u").append(HEX.toHexDigits(text.charAt(j)));
                }
            } else {
                out.append(text, i, next);
            }
            if (out.length() > MAX_ID_LENGTH) {
                out.setLength(lengthWithRoomForMark);
                return out.append(CUT_MARK).toString();
            }
            if (out.length() <= MAX_ID_LENGTH - CUT_MARK.length()) {
                lengthWithRoomForMark = out.length();
            }
            i = next;
        }
        return out.toString();
    }

    private static boolean needsEscape(int codePoint) {
        int type = Character.getType(codePoint);
        return type == Character.CONTROL
            || type == Character.FORMAT
            || type == Character.LINE_SEPARATOR
            || type == Character.PARAGRAPH_SEPARATOR;
    }
}
