package ztn.monitor.multi_table_crud;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lark.oapi.service.bitable.v1.model.AppTableRecord;
import org.apache.commons.cli.*;
import ztn.monitor.pojo.Contant;
import ztn.monitor.utils.FeishuUtil;
import ztn.monitor.utils.JDBCUtil;

import javax.swing.text.html.parser.Parser;
import java.sql.*;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * ClassName: InsertRecordToMultiTable
 * Package: ztn.monitor.multi_table_crud
 * Description:【读取数据库数据，插入到飞书表格。】
 *
 * @Author zt25764
 * @Create 2025/7/16 下午8:51
 * @Version 1.0
 */
public class InsertRecordToMultiTable {
    // 数据库连接配置
    private static final String DB_URL = "jdbc:mysql://10.192.112.95:9130/data_application_group_monitor";
    private static final String DB_USER = "dw_etl";
    private static final String DB_PASSWORD = "dw_etl_FES.2025";
    private static final String DB_NAME = "data_application_group_monitor";
    private static final String TABLE_NAME = "dws_lbu_data_quality_audit_result";


    public static final String TABLE_TOKEN = "GjZ7bebSZaxP4csVCSRcOpqGnJf";
    public static final String TABLE_ID = "tblJikRbTV2UD8Uq";


    private static final String[] FEISHU_KEY_COLUMNS = {
            "监控日期","监控所属账务日期","数据质量指标编码","record_id"
    };
    private static final String[] DB_KEY_COLUMNS = {
            "monitor_date","monitor_accounting_date","quality_indicator_code","record_id"
    };

    //新增字段时：只需要改：FEISHU_COLUMNS、DB_COLUMNS、dbQuery
    private static final String[] FEISHU_COLUMNS = {
            "监控日期","监控所属账务日期","数据质量指标编码","数据质量指标名称"
            ,"数据质量指标标准名称" // 250721:新增字段
            ,"质量维度","所属BU","数据节点","数据分类","财务环节","业务环节","所属系统"
            ,"指标财务链路分类" // 250721:新增字段
            ,"数据总量","正常数据总量","异常数据总量","监控结果值","监控结果","指标提出人","指标关注人","指标排查人","etl时间"
    };
    private static final String[] DB_COLUMNS = {
            "monitor_date","monitor_accounting_date","quality_indicator_code","quality_indicator_name"
            ,"quality_indicator_standard_name" //250721:新增字段
            ,"quality_dimension","inspection_bu","data_node","data_category","financial_stage","business_stage","responsibility_system"
            ,"financial_chain_classification" //250721:新增字段
            ,"total","normal","exception","monitor_value","compare_result","indicator_proposer","indicator_followers","indicator_inspector","__etl_insert_time__"
    };

    // 中文字段-英文字段map映射 【这次是，数据库，写飞书，以数据库列名为 key。】
    private static final Map<String, String> colMap = buildColumnMapping();
    


    public static void main(String[] args) throws JsonProcessingException, SQLException {
        System.out.println("开始，读取数据库数据，写到飞书多维表。。。");
        long begin = System.currentTimeMillis();
        String dbQuery = "select unix_timestamp(monitor_date)*1000 as monitor_date\n" +
                "     ,monitor_accounting_date\n" +
                "     ,quality_indicator_code\n" +
                "     ,quality_indicator_name\n" +
                // 新增字段
                "     ,quality_indicator_standard_name\n" +
                "     ,quality_dimension\n" +
                "     ,inspection_bu\n" +
                "     ,data_node\n" +
                "     ,data_category\n" +
                "     ,financial_stage\n" +
                "     ,business_stage\n" +
                "     ,responsibility_system\n" +
//                "     ,ifnull(responsibility_system,'null') as responsibility_system\n" + // 可以不用SQL提前转换，rs.wasNull(),所以不能调用：value.getClass().getName())
                // 新增字段
                "     ,financial_chain_classification\n" +
                "     ,total\n" +
                "     ,normal\n" +
                "     ,exception\n" +
                "     ,monitor_value\n" +
                "     ,compare_result\n" +
                "     ,cast(indicator_proposer as json) as indicator_proposer\n" + // 库中是null,cast as json  -->"null"
                "     ,cast(indicator_followers as json) as indicator_followers\n" +
                "     ,cast(indicator_inspector as json) as indicator_inspector\n" +
                "     ,unix_timestamp(__etl_insert_time__)*1000 as __etl_insert_time__ from " +
                DB_NAME +"."+ TABLE_NAME+"\n" +
                "where record_id is null;\n";

        System.out.println("查询SQL：" + dbQuery);

        // 1. 从数据库读取数据
        List<HashMap<String, Object>> dbData = readDataFromDatabase(DB_URL, DB_USER, DB_PASSWORD, dbQuery);

        System.out.println("从数据库读出，record_id is null 的待插入的数据条数：" + dbData.size() + " 条数据。。。");
        // 打印list数据
//        ObjectMapper objectMapper = new ObjectMapper();
//        String json = objectMapper.writeValueAsString(dbData);
//        System.out.println("list数据：" + json);

        if (dbData.isEmpty()) {
            System.err.println("No data 要插入，退出程序。。。");
            System.exit(0);
        }

        // 2. 插入数据到飞书表格
        // TODO：官网：在多维表格数据表中新增多条记录，单次调用最多新增 1,000 条记录。数据量大的话要切片，分批调用插入，进行优化
        List result = FeishuUtil.addBatchAppTable(Contant.APP_ID, Contant.APP_SECRET, TABLE_TOKEN, TABLE_ID, dbData);
        System.out.println("批量插入了：" + result.size() + "条数据。。");

        // 3. 拿到返回的 record_id，反写回数据库。
        // TODO：拿到的 record_id 再插入数据库
        String updateSQL = "insert into " + DB_NAME + "." + TABLE_NAME + "(monitor_date,monitor_accounting_date,quality_indicator_code,record_id,__etl_insert_time__)\n" +
                "select ? as monitor_date\n" +
                "     ,? as monitor_accounting_date\n" +
                "     ,? as quality_indicator_code\n" +
                "     ,? as record_id" +
                ",now() as `__etl_insert_time__`;";
        try(Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
            PreparedStatement pstmt = (PreparedStatement) conn.prepareStatement(updateSQL);) {
            // conn.setAutoCommit(false);
            // 设置批量大小
            int batchSize = 500;
            int count = 0;

            for (Object o : result) {
                AppTableRecord record = (AppTableRecord) o;
                Map<String, Object> fieldsMap = record.getFields();
                String recordId = record.getRecordId();
                // 拿到飞书表返回的主键字段和record_id，回写到数据库
                for (int i = 0; i < FEISHU_KEY_COLUMNS.length; i++) {
                    if (fieldsMap.containsKey(FEISHU_KEY_COLUMNS[i])) { // 注意：返回的毫秒级时间戳是，Double类型，不是Long
//                    if (fieldsMap.get(FEISHU_KEY_COLUMNS[i]) instanceof Long ) {
                        if (fieldsMap.get(FEISHU_KEY_COLUMNS[i]) instanceof Double) {
//                        DB_KEY_COLUMNS[i] = (String) fieldsMap.get(FEISHU_KEY_COLUMNS[i]);
//                        Long l = Long.parseLong(DB_KEY_COLUMNS[i]);
                            // 0. 将 Double 转换为 long（避免浮点数精度问题）
                            long l = ((Double) fieldsMap.get(FEISHU_KEY_COLUMNS[i])).longValue();
                            // 1. 转换为 Instant（时间戳 → Instant）
                            Instant instant = Instant.ofEpochMilli(l);
                            // 2. 转换为 LocalDateTime（指定时区，如系统默认时区）
                            LocalDateTime dateTime = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
                            // 3. 定义目标格式（yyyy-MM-dd）
                            DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");
                            // 4. 格式化为字符串
                            String format_date = dateTime.format(formatter);
                            pstmt.setString(i+1, format_date);
                        } else if (fieldsMap.get(FEISHU_KEY_COLUMNS[i]) instanceof String) {
                            DB_KEY_COLUMNS[i] = (String) fieldsMap.get(FEISHU_KEY_COLUMNS[i]);
                            pstmt.setString(i+1, DB_KEY_COLUMNS[i]);
                        }
                    } else {// record_id
                        if(FEISHU_KEY_COLUMNS[i].equals("record_id")){
                            pstmt.setString(i+1, recordId);
                        }else {
                            System.out.println("插入飞书多维表成功后，返回的数据，缺少数据库表的主键字段。。。");
                            // 异常退出
                            System.exit(1);
                        }
                    }
                }

//                System.out.println("updateSQL：" + updateSQL);
                pstmt.addBatch();
                count++;

                // 执行批量插入
                if (count % batchSize == 0 || count == result.size()) {
                    System.out.println("反写了："+ count + "条record_id。。。");
                    pstmt.executeBatch();
                }
            }

            conn.close();
            System.out.println("成功插入 " + result.size() + " 条记录");
            conn.close();
            System.out.println("conn.isClosed()：" + conn.isClosed());
        } catch (SQLException e) {
            e.printStackTrace();
        }


        // 打印所有活动线程：【非守护线程（isDaemon() == false） 会阻止 JVM 退出。】
        // 原因竟是飞书http请求，没有手动关闭client！
        Thread.getAllStackTraces().keySet().forEach(thread -> {
            System.out.println("Thread: " + thread.getName() +
                    " (Daemon: " + thread.isDaemon() + ")");
        });


        long end = System.currentTimeMillis();
        System.out.println("批量插入总耗时：" + (end - begin)/1000 + "s");

        // 先强制退出
        System.exit(0);
    }


    /**
     * 从数据库读取数据，并转换为多维表字段类型
     */
    private static List<HashMap<String, Object>> readDataFromDatabase(String url, String user, String password, String query) {
        List<HashMap<String, Object>> result = new ArrayList<>();
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(query)) {

            // 检查是否有数据
            if (!rs.isBeforeFirst()) { // 更高效的方式：检查是否有数据（不移动游标）
                System.out.println("监控表中，没有record_id 为null的数据，即多维表不进行数据插入...");
                System.exit(0);
            }

            // 获取 ResultSet 元数据（只需一次）
            ResultSetMetaData metaData = rs.getMetaData();
            int columnCount = metaData.getColumnCount();
            ObjectMapper objectMapper = new ObjectMapper();

            // 遍历所有行
            while (rs.next()) {
                HashMap<String, Object> row = new HashMap<>();
                for (int i = 1; i <= columnCount; i++) {
                    String columnName = metaData.getColumnName(i);
                    Object value = rs.getObject(i);// 如果，数据库中该字段值真为空，则value.getClass().getName()); 汇报错，空指针异常。可用rs.wasNull()，判空

                    System.out.println(columnName+" ---> "+value);
//                    System.out.println("value.getClass().getName()): " + value.getClass().getName());
                    // 处理数据库中是 null 字符串，不然写到飞书表中也是null
                    if (value instanceof String && "null".equals(value)) {
                        System.out.println(columnName +"字段值类型为string,且字段值为null。。。");
                        value = "";
                    }

                    // 处理 JSON 字符串转 List<HashMap>
                    if (colMap.get(columnName) != null &&
                            (colMap.get(columnName).equals("指标提出人") ||
                                    colMap.get(columnName).equals("指标关注人") ||
                                    colMap.get(columnName).equals("指标排查人"))) {
                        if (value instanceof String && "\"null\"".equals(value)){// 数据库中就是字符串： "null"
                            System.out.println(colMap.get(columnName) + "：在数据库中是null，不能当作“人员类型，反序列化为List<HashMap<String, Object>>。。。");
                        }else {
                            // 反序列化为：List<HashMap<String, Object>>
                            value = objectMapper.readValue((String) value, new TypeReference<List<HashMap<String, Object>>>() {});
                        }
                    }

                    if (value instanceof String && "\"null\"".equals(value)){// 数据库中就是字符串： "null"
                        List<HashMap<String, Object>> emptyList = new ArrayList<>();
                        row.put(colMap.getOrDefault(columnName, columnName), emptyList); // 防止 colMap.get(columnName) 为 null
                    }else {
                        row.put(colMap.getOrDefault(columnName, columnName), value); // 防止 colMap.get(columnName) 为 null
                    }


                }
                String s = objectMapper.writeValueAsString(row);
                System.out.println("row：---->"+s);
                result.add(row);
            }
        } catch (SQLException e) {
            System.err.println("Database error: " + e.getMessage());
        } catch (JsonProcessingException e) {
            throw new RuntimeException("JSON 解析错误: " + e.getMessage(), e);
        }
        return result;
    }

    /**
     * 将 FEISHU_COLUMNS 和 TABLE_COLUMNS 映射成 Map<飞书字段名, 数据库字段名>
     */
    public static Map<String, String> buildColumnMapping() {
        if (FEISHU_COLUMNS.length != DB_COLUMNS.length) {
            throw new IllegalStateException("FEISHU_COLUMNS 和 TABLE_COLUMNS 长度不一致！");
        }

        Map<String, String> columnMapping = new HashMap<>();
        for (int i = 0; i < FEISHU_COLUMNS.length; i++) {
            columnMapping.put(DB_COLUMNS[i], FEISHU_COLUMNS[i]);
        }
        return columnMapping;
    }
}
