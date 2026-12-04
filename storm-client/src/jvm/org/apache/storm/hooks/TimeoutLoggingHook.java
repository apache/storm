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
import org.apache.storm.hooks.info.SpoutFailInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logs message id and root id of timed-out spout tuple trees at INFO. Line breaks and control
 * characters in the id are escaped.
 */
public class TimeoutLoggingHook extends BaseTaskHook {
    private static final Logger LOG = LoggerFactory.getLogger(TimeoutLoggingHook.class);
    private static final HexFormat HEX = HexFormat.of();

    @Override
    public void spoutFail(SpoutFailInfo info) {
        if (info.reason == SpoutFailInfo.Reason.TIMEOUT && LOG.isInfoEnabled()) {
            LOG.info("Timed out: {} (root id {})", textOf(info.messageId), info.rootId);
        }
    }

    private static String textOf(Object messageId) {
        String text;
        try {
            text = String.valueOf(messageId);
        } catch (OutOfMemoryError e) {
            throw e;
        } catch (Throwable t) {
            // user code, must not kill the worker
            text = null;
        }
        if (text == null) {
            return "<toString() of " + messageId.getClass().getName() + " failed>";
        }
        return escape(text);
    }

    private static String escape(String text) {
        StringBuilder escaped = null;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (needsEscape(c)) {
                if (escaped == null) {
                    escaped = new StringBuilder(text.length() + 8).append(text, 0, i);
                }
                escaped.append("\\u").append(HEX.toHexDigits(c));
            } else if (escaped != null) {
                escaped.append(c);
            }
        }
        return escaped == null ? text : escaped.toString();
    }

    private static boolean needsEscape(char c) {
        int type = Character.getType(c);
        return type == Character.CONTROL
            || type == Character.LINE_SEPARATOR
            || type == Character.PARAGRAPH_SEPARATOR;
    }
}
