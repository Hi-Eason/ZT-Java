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


package com.starrocks.planner;

import com.google.common.base.Joiner;
import com.google.common.base.MoreObjects;
import com.google.common.collect.Lists;
import com.starrocks.analysis.Analyzer;
import com.starrocks.analysis.Expr;
import com.starrocks.analysis.ExprSubstitutionMap;
import com.starrocks.analysis.SlotDescriptor;
import com.starrocks.analysis.SlotRef;
import com.starrocks.analysis.TupleDescriptor;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.JDBCResource;
import com.starrocks.catalog.JDBCTable;
import com.starrocks.common.StarRocksException;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.AstToStringBuilder;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TJDBCScanNode;
import com.starrocks.thrift.TPlanNode;
import com.starrocks.thrift.TPlanNodeType;
import com.starrocks.thrift.TScanRangeLocations;
import org.apache.logging.log4j.LogManager;//lihx
import org.apache.logging.log4j.Logger;//lihx

import java.util.ArrayList;
import java.util.List;

/**
 * full scan on JDBC table.
 */
public class JDBCScanNode extends ScanNode {
         private static final Logger LOG = LogManager.getLogger(JDBCScanNode.class);//lihx

    private final List<String> columns = new ArrayList<>();
    private final List<String> filters = new ArrayList<>();
    private String tableName;
    private JDBCTable table;

    public JDBCScanNode(PlanNodeId id, TupleDescriptor desc, JDBCTable tbl) {
        super(id, desc, "SCAN JDBC");
        table = tbl;
        String objectIdentifier = getIdentifierSymbol();
        tableName = objectIdentifier + tbl.getCatalogTableName() + objectIdentifier;
                        if(isDremio()){//lihx
            LOG.info("Processing Dremio table: {}", tbl.getCatalogTableName());
            tableName = tbl.getCatalogTableName().replace("`", "");
            tableName = tableName.replace("\"", "");
            if(tableName.contains(".")){
                String[] tbs = tableName.split("\\.");
                StringBuilder sb = new StringBuilder();
                int index = 0;
                for(String tb : tbs){
                    sb.append("\""+tb+"\"");
                    if(index < tbs.length - 1){
                        sb.append(".");
                    }
                    index++;
                }
                tableName = sb.toString();
                LOG.info("Processed Dremio table: {}", tableName);
            }else{
                tableName="\""+tableName+"\"";
            }
        }
    }

    @Override
    protected String debugString() {
        MoreObjects.ToStringHelper helper = MoreObjects.toStringHelper(this);
        return helper.addValue(super.debugString()).toString();
    }

    @Override
    public void finalizeStats(Analyzer analyzer) throws StarRocksException {
        createJDBCTableColumns();
        createJDBCTableFilters();
        computeStats(analyzer);
    }

    public void computeColumnsAndFilters() {
        createJDBCTableColumns();
        createJDBCTableFilters();
    }

    @Override
    protected String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
        StringBuilder output = new StringBuilder();
        output.append(prefix).append("TABLE: ").append(tableName).append("\n");
        output.append(prefix).append("QUERY: ").append(getJDBCQueryStr()).append("\n");
        return output.toString();
    }

    private String getJDBCQueryStr() {
        StringBuilder sql = new StringBuilder("SELECT ");
        sql.append(Joiner.on(", ").join(columns));
        sql.append(" FROM ").append(tableName);

        if (!filters.isEmpty()) {
            sql.append(" WHERE (");
            sql.append(Joiner.on(") AND (").join(filters));
            sql.append(")");
        }
                String finalSql = sql.toString();
        // 打印执行的 SQL 语句 - 支持 Dremio Arrow Flight SQL lihx
        LOG.info("Executing JDBC SQL for table {}: {}", tableName, finalSql);
        
        return finalSql;

    }

    private void createJDBCTableColumns() {
        String objectIdentifier = getIdentifierSymbol();
        for (SlotDescriptor slot : desc.getSlots()) {
            if (!slot.isMaterialized()) {
                continue;
            }
            Column col = slot.getColumn();
            String colName = col.getName();
            if(isDremio()){//lihx
                colName = colName.replace("`", "");
                colName = colName.replace("\"", "");
            }
            columns.add(objectIdentifier + colName + objectIdentifier);

        }
        // this happends when count(*)
        if (0 == columns.size()) {
            columns.add("*");
        }
    }

    private boolean isMysql() {
        JDBCResource resource = (JDBCResource) GlobalStateMgr.getCurrentState().getResourceMgr()
                .getResource(table.getResourceName());
        // Compatible with jdbc catalog
        String jdbcURI = resource != null ? resource.getProperty(JDBCResource.URI) : table.getConnectInfo(JDBCResource.URI);
        return jdbcURI.startsWith("jdbc:mysql");
    }

        private boolean isDremio() {//lihx
        try {
            String resourceName = table.getResourceName();
            String jdbcURI;
            String driverClass;
            
            if (resourceName != null) {
                // 使用 JDBC Resource 的情况
                JDBCResource resource = (JDBCResource) GlobalStateMgr.getCurrentState().getResourceMgr()
                        .getResource(resourceName);
                jdbcURI = resource != null ? resource.getProperty(JDBCResource.URI) : null;
                driverClass = resource != null ? resource.getProperty(JDBCResource.DRIVER_CLASS) : null;
            } else {
                // 使用 JDBC Catalog 的情况，直接从 properties 获取
                jdbcURI =  table.getConnectInfo(JDBCResource.URI);
                driverClass = table.getConnectInfo(JDBCResource.DRIVER_CLASS);
            }
            
            if (jdbcURI == null) { 
                return false;
            }
            
            boolean isDremio = jdbcURI.startsWith("jdbc:dremio") || 
                              (driverClass != null && driverClass.toLowerCase().contains("dremio"));
            
            return isDremio;
        } catch (Exception e) {
            LOG.info("Error checking if Dremio connection: {}", e.getMessage());
            return false;
        }
    }


    private String getIdentifierSymbol() {
       // 支持不同数据库的标识符符号
        if (isMysql()) {
            return "`";
        } else if (isDremio()) {//lihx
            // Dremio Arrow Flight SQL 使用双引号作为标识符
            return "\"";
        }
        return "";
    }

    private void createJDBCTableFilters() {
        if (conjuncts.isEmpty()) {
            return;
        }
        List<SlotRef> slotRefs = Lists.newArrayList();
        Expr.collectList(conjuncts, SlotRef.class, slotRefs);
        ExprSubstitutionMap sMap = new ExprSubstitutionMap();
        String identifier = getIdentifierSymbol();
        for (SlotRef slotRef : slotRefs) {
            SlotRef tmpRef = (SlotRef) slotRef.clone();
            tmpRef.setTblName(null);
            String label = tmpRef.getLabel();
            if(isDremio()){//lihx
                label = label.replace("`", "");
                label = label.replace("\"", "");
            }
            tmpRef.setLabel(identifier + label + identifier);
            sMap.put(slotRef, tmpRef);
        }

        ArrayList<Expr> jdbcConjuncts = Expr.cloneList(conjuncts, sMap);
        for (Expr p : jdbcConjuncts) {
            p = p.replaceLargeStringLiteral();
            filters.add(AstToStringBuilder.toString(p));
        }
    }

    @Override
    public boolean canUseRuntimeAdaptiveDop() {
        return true;
    }

    @Override
    protected void toThrift(TPlanNode msg) {
        msg.node_type = TPlanNodeType.JDBC_SCAN_NODE;
        msg.jdbc_scan_node = new TJDBCScanNode();
        msg.jdbc_scan_node.setTuple_id(desc.getId().asInt());
        msg.jdbc_scan_node.setTable_name(tableName);
        msg.jdbc_scan_node.setColumns(columns);
        msg.jdbc_scan_node.setFilters(filters);
        msg.jdbc_scan_node.setLimit(limit);
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        return null;
    }

    @Override
    public void computeStats(Analyzer analyzer) {
        super.computeStats(analyzer);
    }

}
