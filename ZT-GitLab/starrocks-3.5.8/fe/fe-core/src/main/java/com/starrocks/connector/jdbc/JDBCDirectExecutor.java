// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.connector.jdbc;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.PrimitiveType;
import com.starrocks.catalog.ScalarType;
import com.starrocks.catalog.Type;
import com.starrocks.common.DdlException;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.qe.ShowResultSet;
import com.starrocks.qe.ShowResultSetMetaData;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

/**
 * JDBCDirectExecutor 负责直接在 JDBC 数据源上执行 SQL 语句
 * 主要用于执行 DDL、DML 和其他非查询语句
 * lihx
 */
public class JDBCDirectExecutor {

    private static final Logger LOG = LogManager.getLogger(JDBCDirectExecutor.class);

    /**
     * 直接在 JDBC 数据源上执行 SQL 语句
     * 
     * @param metadata JDBC metadata 对象，用于获取数据库连接
     * @param sql 要执行的 SQL 语句
     * @return ShowResultSet 执行结果
     * @throws DdlException 如果执行失败
     */
    public static ShowResultSet execute(JDBCMetadata metadata, String sql) throws DdlException {
        LOG.info("Executing SQL directly on JDBC datasource: {}", sql);
        
        Connection connection = null;
        Statement statement = null;
        ResultSet resultSet = null;
        
        try {
            connection = metadata.getConnection();
            statement = connection.createStatement();
            
            // 执行 SQL 语句
            boolean hasResultSet = statement.execute(sql);
            
            if (hasResultSet) {
                // 如果有结果集，返回查询结果
                resultSet = statement.getResultSet();
                return buildResultSet(resultSet);
            } else {
                // 如果没有结果集（DDL/DML），返回影响的行数
                int updateCount = statement.getUpdateCount();
                return buildUpdateCountResultSet(updateCount, sql);
            }
            
        } catch (SQLException e) {
            LOG.error("Failed to execute SQL on JDBC datasource: {}", sql, e);
            throw new DdlException("Failed to execute SQL on JDBC datasource: " + e.getMessage(), e);
        } finally {
            // 清理资源
            closeQuietly(resultSet);
            closeQuietly(statement);
            closeQuietly(connection);
        }
    }

    /**
     * 将 JDBC ResultSet 转换为 StarRocks ShowResultSet
     */
    private static ShowResultSet buildResultSet(ResultSet rs) throws SQLException {
        ResultSetMetaData metaData = rs.getMetaData();
        int columnCount = metaData.getColumnCount();
        
        // 构建列元数据
        List<Column> columns = new ArrayList<>();
        for (int i = 1; i <= columnCount; i++) {
            String columnName = metaData.getColumnLabel(i);
            Type columnType = convertJdbcTypeToStarRocksType(metaData.getColumnType(i));
            columns.add(new Column(columnName, columnType, false));
        }
        
        ShowResultSetMetaData resultSetMetaData = new ShowResultSetMetaData(columns);
        
        // 读取数据行
        List<List<String>> rows = new ArrayList<>();
        while (rs.next()) {
            List<String> row = new ArrayList<>();
            for (int i = 1; i <= columnCount; i++) {
                Object value = rs.getObject(i);
                row.add(value == null ? "NULL" : value.toString());
            }
            rows.add(row);
        }
        
        return new ShowResultSet(resultSetMetaData, rows);
    }

    /**
     * 为 UPDATE/INSERT/DELETE 等操作构建结果集
     */
    private static ShowResultSet buildUpdateCountResultSet(int updateCount, String sql) {
        List<Column> columns = Lists.newArrayList();
        columns.add(new Column("Result", ScalarType.createVarchar(256), false));
        
        ShowResultSetMetaData metaData = new ShowResultSetMetaData(columns);
        
        List<List<String>> rows = Lists.newArrayList();
        List<String> row = Lists.newArrayList();
        
        // 判断 SQL 类型并返回相应的消息
        String sqlUpper = sql.trim().toUpperCase();
        if (sqlUpper.startsWith("INSERT") || sqlUpper.startsWith("UPDATE") || 
            sqlUpper.startsWith("DELETE")) {
            row.add(String.format("Query OK, %d rows affected", updateCount));
        } else if (sqlUpper.startsWith("CREATE") || sqlUpper.startsWith("ALTER") || 
                   sqlUpper.startsWith("DROP")) {
            row.add("Query OK, 0 rows affected");
        } else {
            row.add("Query OK");
        }
        
        rows.add(row);
        
        return new ShowResultSet(metaData, rows);
    }

    /**
     * 将 JDBC 数据类型转换为 StarRocks 数据类型
     */
    private static Type convertJdbcTypeToStarRocksType(int jdbcType) {
        switch (jdbcType) {
            case Types.BOOLEAN:
            case Types.BIT:
                return Type.BOOLEAN;
            case Types.TINYINT:
                return Type.TINYINT;
            case Types.SMALLINT:
                return Type.SMALLINT;
            case Types.INTEGER:
                return Type.INT;
            case Types.BIGINT:
                return Type.BIGINT;
            case Types.FLOAT:
            case Types.REAL:
                return Type.FLOAT;
            case Types.DOUBLE:
                return Type.DOUBLE;
            case Types.DECIMAL:
            case Types.NUMERIC:
                return ScalarType.createDecimalV3Type(PrimitiveType.DECIMAL128, 27, 9);
            case Types.CHAR:
                return ScalarType.createCharType(255);
            case Types.VARCHAR:
            case Types.LONGVARCHAR:
                return ScalarType.createVarcharType(65535);
            case Types.DATE:
                return Type.DATE;
            case Types.TIME:
                return Type.TIME;
            case Types.TIMESTAMP:
                return Type.DATETIME;
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
            case Types.BLOB:
                return ScalarType.createVarcharType(65535);
            case Types.CLOB:
                return ScalarType.createVarcharType(65535);
            default:
                return ScalarType.createVarcharType(65535);
        }
    }

    /**
     * 安全关闭 ResultSet
     */
    private static void closeQuietly(ResultSet rs) {
        if (rs != null) {
            try {
                rs.close();
            } catch (SQLException e) {
                LOG.warn("Failed to close ResultSet", e);
            }
        }
    }

    /**
     * 安全关闭 Statement
     */
    private static void closeQuietly(Statement stmt) {
        if (stmt != null) {
            try {
                stmt.close();
            } catch (SQLException e) {
                LOG.warn("Failed to close Statement", e);
            }
        }
    }

    /**
     * 安全关闭 Connection
     */
    private static void closeQuietly(Connection conn) {
        if (conn != null) {
            try {
                conn.close();
            } catch (SQLException e) {
                LOG.warn("Failed to close Connection", e);
            }
        }
    }
}

