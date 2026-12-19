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

package org.apache.storm.hdfs.spout;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.storm.validation.ConfigValidation;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

public class ConfigsTest {

    public static void verifyBad(String key, Object value) {
        Map<String, Object> conf = new HashMap<>();
        conf.put(key, value);
        try {
            ConfigValidation.validateFields(conf);
            fail("Expected " + key + " = " + value + " to throw Exception, but it didn't");
        } catch (IllegalArgumentException e) {
            //good
        }
    }

    @Test
    public void testGood() {
        Map<String, Object> conf = new HashMap<>();
        Map<String, String> hdfsConf = new HashMap<>();
        hdfsConf.put("A", "B");
        conf.put(Configs.DEFAULT_HDFS_CONFIG_KEY, hdfsConf);
        ConfigValidation.validateFields(conf);
    }

    @Test
    public void testBad() {
        verifyBad(Configs.DEFAULT_HDFS_CONFIG_KEY, 100);
    }

    @Test
    public void testRemovedKeysAreReported() {
        Map<String, Object> conf = new HashMap<>();
        conf.put(Configs.DEFAULT_HDFS_CONFIG_KEY, new HashMap<String, String>());
        assertEquals(Collections.emptyList(), HdfsSpout.warnOnRemovedConfigKeys(conf));

        conf.put("hdfsspout.source.dir", "/input/source");
        conf.put("hdfsspout.commit.count", 100);
        assertEquals(Arrays.asList("hdfsspout.source.dir", "hdfsspout.commit.count"),
            HdfsSpout.warnOnRemovedConfigKeys(conf));
    }
}
