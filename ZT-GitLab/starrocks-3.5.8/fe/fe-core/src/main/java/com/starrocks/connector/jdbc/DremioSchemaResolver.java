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
import com.starrocks.catalog.JDBCTable;
import com.starrocks.catalog.PrimitiveType;
import com.starrocks.catalog.ScalarType;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
import com.starrocks.common.DdlException;
import com.starrocks.common.SchemaConstants;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.Type;
import com.starrocks.catalog.PrimitiveType;
import com.starrocks.catalog.ScalarType;
import com.starrocks.common.DdlException;
import com.starrocks.common.SchemaConstants;
import com.starrocks.connector.exception.StarRocksConnectorException;

/**
 * lihx
 * DremioSchemaResolver - 支持传统 Dremio JDBC 驱动的连接器
 * 基于 Dremio JDBC 驱动实现
 * 参考: https://docs.dremio.com/current/client-applications/drivers/jdbc
 */
public class DremioSchemaResolver extends JDBCSchemaResolver {
    private static final Logger LOG = LogManager.getLogger(DremioSchemaResolver.class);
    private String catalogName;
    private Map<String, String> properties;
    private String default_dbs;

    public DremioSchemaResolver(String catalogName,Map<String, String> properties) {
        this.catalogName = catalogName;
        this.properties = properties;
        if(properties.containsKey("default_dbs")){
            this.default_dbs = properties.get("default_dbs");
        }
        LOG.info("lihx: DremioSchemaResolver:catalogName:{} properties:{} default_dbs:{}", catalogName, properties, default_dbs);
    }

    public Collection<String> listSchemas(Connection connection) {
        try (ResultSet resultSet = connection.getMetaData().getSchemas()) {
            ImmutableSet.Builder<String> schemaNames = ImmutableSet.builder();
            while (resultSet.next()) {
                String schemaName = resultSet.getString("TABLE_SCHEM");
                
                // 跳过系统库
                if (schemaName.equalsIgnoreCase("information_schema") || schemaName.equalsIgnoreCase("mysql")) {
                    continue;
                }
                
                // 如果配置了 default_dbs，只返回匹配的库
                if (default_dbs != null) {
                    // default_dbs 支持逗号分隔多个前缀，如 "db1,db2,db3"
                    String[] dbPrefixes = default_dbs.split(",");
                    boolean matched = false;
                    for (String prefix : dbPrefixes) {
                        prefix = prefix.trim(); // 去除空格
                        if (schemaName.startsWith(prefix)) {
                            matched = true;
                            break;
                        }
                    }
                    if (matched) {
                        schemaNames.add(schemaName);
                    }
                } else {
                    // 没配置 default_dbs，返回所有库（除了系统库）
                    schemaNames.add(schemaName);
                }
            }
            return schemaNames.build();
        } catch (SQLException e) {
            throw new StarRocksConnectorException(e.getMessage());
        }
    }



    @Override
    public ResultSet getTables(Connection connection, String dbName) throws SQLException { 
        // Dremio JDBC 驱动支持的表类型：TABLE, VIEW, SYSTEM_TABLE
        // 参考: https://docs.dremio.com/current/client-applications/drivers/jdbc
        return connection.getMetaData().getTables(connection.getCatalog(), dbName, null,
                new String[] {"TABLE", "VIEW", "SYSTEM_TABLE"});
    }

    @Override
    public ResultSet getColumns(Connection connection, String dbName, String tblName) throws SQLException {
        // lihx: 在查询具体表结构之前，先触发该表的元数据发现
        // 这是解决 "Unknown table" 错误的关键！
        // 无条件刷新元数据，确保表信息是最新的
        triggerTableMetadataDiscovery(connection, dbName, tblName);
        
        return connection.getMetaData().getColumns(connection.getCatalog(), dbName, tblName, "%");
    }

    @Override
    public List<Column> convertToSRTable(ResultSet columnSet) throws SQLException {
        List<Column> fullSchema = Lists.newArrayList();
        while (columnSet.next()) {
            Type type = convertColumnType(columnSet.getInt("DATA_TYPE"),
                    columnSet.getString("TYPE_NAME"),
                    columnSet.getInt("COLUMN_SIZE"),
                    columnSet.getInt("DECIMAL_DIGITS"));

            String comment = "";
            // Add try-catch to prevent exceptions when the metadata of some databases does not contain REMARKS
            try {
                if (columnSet.getString("REMARKS") != null) {
                    comment = columnSet.getString("REMARKS");
                }
            } catch (SQLException ignored) { }

            fullSchema.add(new Column(columnSet.getString("COLUMN_NAME"), type,
                    columnSet.getString("IS_NULLABLE").equals(SchemaConstants.YES), comment));
        }
        return fullSchema;
    }

    @Override
    public Table getTable(long id, String name, List<Column> schema, String dbName, String catalogName,
                          Map<String, String> properties) throws DdlException {
                            
        Map<String, String> newProp = new HashMap<>(properties);
        // Dremio 使用双引号包围标识符
        newProp.putIfAbsent(JDBCTable.JDBC_TABLENAME, "\"" + dbName + "\"" + "." + "\"" + name + "\"");
        return new JDBCTable(id, name, schema, dbName, catalogName, newProp);
    }

    @Override
    public Table getTable(long id, String name, List<Column> schema, List<Column> partitionColumns, String dbName,
                          String catalogName, Map<String, String> properties) throws DdlException {
        Map<String, String> newProp = new HashMap<>(properties);
        newProp.putIfAbsent(JDBCTable.JDBC_TABLENAME, "\"" + dbName + "\"" + "." + "\"" + name + "\"");
        return new JDBCTable(id, name, schema, partitionColumns, dbName, catalogName, newProp);
    }

    @Override
    public Type convertColumnType(int dataType, String typeName, int columnSize, int digits) throws SQLException {
        // Dremio Arrow Flight SQL 支持的数据类型映射
        // 参考: https://arrow.apache.org/docs/format/FlightSql.html
        
        // 添加空值检查，防止NullPointerException
        if (typeName == null || typeName.trim().isEmpty()) {
            LOG.warn("Type name is null or empty for dataType: {}, using VARCHAR as default", dataType);
            return Type.VARCHAR;
        }
        
        switch (dataType) {
            case Types.BOOLEAN:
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
                return Type.FLOAT;
            case Types.DOUBLE:
                return Type.DOUBLE;
            case Types.DECIMAL:
            case Types.NUMERIC:
                if (digits == 0) {
                    return ScalarType.createUnifiedDecimalType(columnSize);
                } else {
                    return ScalarType.createUnifiedDecimalType(columnSize, digits);
                }
            case Types.CHAR:
                return ScalarType.createCharType(columnSize);
            case Types.VARCHAR:
            case Types.LONGVARCHAR:
                if (columnSize == -1) {
                    return Type.VARCHAR;
                } else {
                    return ScalarType.createVarcharType(columnSize);
                }
            case Types.BINARY:
                return ScalarType.createCharType(columnSize);
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
                if (columnSize == -1) {
                    return Type.VARCHAR;
                } else {
                    return ScalarType.createVarcharType(columnSize);
                }
            case Types.DATE:
                return Type.DATE;
            case Types.TIME:
                return Type.TIME;
            case Types.TIMESTAMP:
                return Type.DATETIME;
            case Types.CLOB:
                return Type.VARCHAR;
            case Types.BLOB:
                return Type.VARCHAR;
            case Types.ARRAY:
                // Dremio Arrow Flight SQL 支持数组类型，映射为 VARCHAR
                return Type.VARCHAR;
            case Types.STRUCT:
                // Dremio Arrow Flight SQL 支持结构类型，映射为 VARCHAR
                return Type.VARCHAR;
            case Types.OTHER:
                // 处理 Dremio Arrow Flight SQL 特有的类型
                // typeName已经在前面检查过不为null
                typeName = typeName.toLowerCase();
                if (typeName.contains("interval")) {
                    return Type.VARCHAR;
                } else if (typeName.contains("json")) {
                    return Type.VARCHAR;
                } else if (typeName.contains("map")) {
                    return Type.VARCHAR;
                } else if (typeName.contains("union")) {
                    return Type.VARCHAR;
                } else if (typeName.contains("arrow")) {
                    // 处理Arrow特有类型
                    return Type.VARCHAR;
                } else if (typeName.contains("struct")) {
                    // 处理结构类型
                    return Type.VARCHAR;
                }
                LOG.warn("Unknown Dremio Arrow Flight SQL OTHER type: {}, using VARCHAR", typeName);
                return Type.VARCHAR;
            default:
                LOG.warn("Unknown Dremio Arrow Flight SQL data type: {} ({})", typeName, dataType);
                return Type.VARCHAR;
        }
    }

    @Override
    public boolean checkAndSetSupportPartitionInformation(Connection connection) {
        // Dremio 目前不支持分区信息
        supportPartitionInformation = false;
        return false;
    }

    // lihx: 触发具体表的元数据发现，解决 "Unknown table" 错误
    private void triggerTableMetadataDiscovery(Connection connection, String dbName, String tblName) {
        String fullSchema = dbName + "." + tblName;
        fullSchema = fullSchema.replace("`", "");
        fullSchema = fullSchema.replace("\"", "");
        String[] tbs = fullSchema.split("\\.");
        StringBuilder sb = new StringBuilder();
        int index = 0;
        for (String tb : tbs) {
            sb.append("\"").append(tb).append("\"");
            if (index < tbs.length - 1) {
                sb.append(".");
            }
            index++;
        }
        fullSchema = sb.toString();
        
        // 尝试多种 Dremio 元数据刷新命令
        String[] refreshCommands = {
            String.format("ALTER PDS %s REFRESH METADATA", fullSchema),
            String.format("REFRESH METADATA %s", fullSchema),
            String.format("INVALIDATE METADATA %s", fullSchema),
            String.format("ALTER DATASET %s REFRESH METADATA", fullSchema)
        };
        
        boolean success = false;
        for (String refreshQuery : refreshCommands) {
            try {
                LOG.info("Trying to refresh metadata with command: {}", refreshQuery);
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute(refreshQuery);
                    LOG.info("Successfully executed metadata refresh command: {}", refreshQuery);
                    success = true;
                    break;
                }
            } catch (SQLException e) {
                LOG.debug("Failed to execute metadata refresh command '{}': {}", refreshQuery, e.getMessage());
                // 继续尝试下一个命令
            }
        }
        
        if (!success) {
            LOG.warn("Failed to refresh metadata for table {}.{} using any of the refresh commands", dbName, tblName);
        }
    }

}
