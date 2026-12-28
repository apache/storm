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

package org.apache.storm.jdbc.mapper;

import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.storm.jdbc.common.Column;
import org.apache.storm.jdbc.common.ConnectionProvider;
import org.apache.storm.jdbc.common.HikariCPConnectionProvider;
import org.apache.storm.jdbc.common.JdbcClient;
import org.apache.storm.trident.tuple.TridentTupleView;
import org.apache.storm.tuple.Fields;
import org.apache.storm.tuple.ITuple;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class SimpleJdbcMapperNullValuesTest {

    private static final String TABLE_NAME = "NULLABLE_COLUMNS";
    private static final List<Column> SCHEMA = Arrays.asList(
            new Column<>("ID", Types.INTEGER),
            new Column<>("C_VARCHAR", Types.VARCHAR),
            new Column<>("C_INTEGER", Types.INTEGER),
            new Column<>("C_SMALLINT", Types.SMALLINT),
            new Column<>("C_BIGINT", Types.BIGINT),
            new Column<>("C_DOUBLE", Types.DOUBLE),
            new Column<>("C_BIT", Types.BIT),
            new Column<>("C_DATE", Types.DATE),
            new Column<>("C_TIME", Types.TIME),
            new Column<>("C_TIMESTAMP", Types.TIMESTAMP));
    private static final Fields FIELDS = new Fields(SCHEMA.stream().map(Column::getColumnName).toList());

    private ConnectionProvider connectionProvider;
    private JdbcClient client;

    @BeforeEach
    public void setup() {
        Map<String, Object> config = new HashMap<>();
        config.put("dataSourceClassName", "org.hsqldb.jdbc.JDBCDataSource");
        config.put("dataSource.url", "jdbc:hsqldb:mem:nullvalues");
        config.put("dataSource.user", "SA");
        config.put("dataSource.password", "");
        connectionProvider = new HikariCPConnectionProvider(config);
        connectionProvider.prepare();
        client = new JdbcClient(connectionProvider, 60);
        client.executeSql("create table " + TABLE_NAME + " (id integer, c_varchar varchar(100), c_integer integer, "
                + "c_smallint smallint, c_bigint bigint, c_double double, c_bit bit(1), c_date date, c_time time, "
                + "c_timestamp timestamp)");
    }

    @AfterEach
    public void tearDown() {
        client.executeSql("drop table " + TABLE_NAME);
        connectionProvider.cleanup();
    }

    @Test
    public void testSqlNullIsSelectedAsNull() {
        List<Column> idOnly = Collections.singletonList(new Column<>("ID", 1, Types.INTEGER));
        client.executeInsertQuery("insert into " + TABLE_NAME + " (id) values (?)", Collections.singletonList(idOnly));

        assertAllNullExceptId(selectSingleRow());
    }

    @Test
    public void testNullTupleValuesAreInsertedAsSqlNull() {
        insert(1, null, null, null, null, null, null, null, null, null);

        String where = SCHEMA.stream().skip(1).map(c -> c.getColumnName() + " is null").collect(Collectors.joining(" and "));
        assertEquals(1, client.select("select id from " + TABLE_NAME + " where " + where, Collections.emptyList()).size());
    }

    @Test
    public void testZeroAndFalseAreNotSelectedAsNull() {
        insert(1, "", 0, (short) 0, 0L, 0.0, false, 0L, 0L, 0L);

        assertEquals(Arrays.asList(1, "", 0, (short) 0, 0L, 0.0, false),
                selectSingleRow().subList(0, 7).stream().map(Column::getVal).toList());
    }

    private void insert(Object... values) {
        ITuple tuple = TridentTupleView.createFreshTuple(FIELDS, values);
        client.insert(TABLE_NAME, Collections.singletonList(new SimpleJdbcMapper(SCHEMA).getColumns(tuple)));
    }

    private List<Column> selectSingleRow() {
        List<List<Column>> rows = client.select("select * from " + TABLE_NAME, Collections.emptyList());
        assertEquals(1, rows.size());
        assertEquals(SCHEMA.size(), rows.get(0).size());
        return rows.get(0);
    }

    private void assertAllNullExceptId(List<Column> row) {
        assertEquals(1, row.get(0).getVal());
        for (Column column : row.subList(1, row.size())) {
            assertNull(column.getVal(), column.getColumnName());
        }
    }
}
