package ztn.monitor.multi_table_crud;

/**
 * ClassName: FeishuTableDataImporter
 * Package: ztn.monitor.utils
 * Description: 【删除多维表上，同主键，早期的记录，只保持最新一条记录。】
 *
 * @Author zt25764
 * @Create 2025/7/16 下午2:15
 * @Version 1.0
 */

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.lark.oapi.service.bitable.v1.model.AppTableRecord;
import ztn.monitor.pojo.Contant;
import ztn.monitor.pojo.MonitorTable;
import ztn.monitor.utils.FeishuUtil;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

public class DeleteByIdFromMultiTable {

    private static final String DB_NAME = "data_application_group_monitor";
    private static final String TABLE_NAME = "dws_lbu_data_quality_audit_result";

    public static final String TABLE_TOKEN = "GjZ7bebSZaxP4csVCSRcOpqGnJf";
    public static final String TABLE_ID = "tblJikRbTV2UD8Uq";

    // 固定的数据库表字段名（共34个）
    private static final String[] FEISHU_COLUMNS = {
            "监控日期","监控所属账务日期","数据质量指标编码","record_id","etl时间"
    };

    private static final String[] TABLE_COLUMNS = {
            "monitor_date","monitor_accounting_date","quality_indicator_code","record_id","__etl_insert_time__"
    };

    // 中文字段-英文字段map映射
    private static final Map<String, String> colMap = buildColumnMapping();



    public static void main(String[] args) throws JsonProcessingException {
        System.out.println("开始，读取监控多维表数据，比较出同一天的最新一条，其他数据进行删除。。。");
        long begin = System.currentTimeMillis();

        // 1、全表查询多维表指定字段，并反序列化为List<MonitorTable>返回
        List list = FeishuUtil.searchAppTablePartField(Contant.APP_ID, Contant.APP_SECRET, TABLE_TOKEN, TABLE_ID, null, null);

        System.out.println("飞书数据量："+ list.size());
        List<MonitorTable> records = new ArrayList<>();

        for (Object o : list) {
            AppTableRecord recordMap = (AppTableRecord) o;
            // fieldsMap：每行数据的map
            Map<String, Object> fieldsMap = recordMap.getFields();

            JSONObject jsonFields = (JSONObject) JSONObject.toJSON(fieldsMap);
//            System.out.println("飞书多维表返回的数据：" + jsonFields.toString());

            String recordId = recordMap.getRecordId();
            // 序列化：将Java对象，转化为Json字符串
            ObjectMapper objectMapper = new ObjectMapper();
            String feiShuJson = objectMapper.writeValueAsString(fieldsMap);
//            System.out.println("序列化后，feiShuJson = " + feiShuJson);

            HashMap<String, Object> jsonMap = new HashMap<>();

            MonitorTable monitorTable = null;
            try {
                // 2. 反序列化 JSON 到 Java 对象
                monitorTable = objectMapper.readValue(feiShuJson, MonitorTable.class);
//                System.out.println("反序列化：" + monitorTable.toString());
            }catch (Exception e) {
                e.printStackTrace();  // 打印详细错误
                // 反序列化失败时：检查是否是某个字段的问题
                JsonNode root = objectMapper.readTree(feiShuJson);
                System.out.println("数据类型字段值: " + root.path("数据类型").asText());
            }
            monitorTable.setRecord_id(recordId);
            records.add(monitorTable);
        }

        
        // 2、比较List<MonitorTable>，中每个Java对象中三个主键（monitor_date,monitor_accounting_date,quality_indicator_code）属性内容（字符串类型）是否相同？存在两个及以上组合键相同，则根据__etl_insert_time__（Number类型）倒叙排序，记录除了拥有最大__etl_insert_time__对象，以外其他对象的record_id，根据record_i来删除多维表数据
        List<String> toDeleteIds = findDuplicateRecordIdsToDelete(records);

        if (toDeleteIds.size() > 0) {
            // 列表和数组的相互转换
            String[] toDeleteIdsArr = toDeleteIds.toArray(new String[0]);

            // 3、调用飞书多维表，删除API，进行删除
            FeishuUtil.deleteBatchAppTable(Contant.APP_ID, Contant.APP_SECRET, TABLE_TOKEN, TABLE_ID,toDeleteIdsArr);
        }else {
            System.out.println("多维表上，没有需要删除的重复数据。。。");
        }

        // 打印所有活动线程：【非守护线程（isDaemon() == false） 会阻止 JVM 退出。】
        // 原因竟是飞书http请求，没有手动关闭client！
        Thread.getAllStackTraces().keySet().forEach(thread -> {
            System.out.println("Thread: " + thread.getName() +
                    " (Daemon: " + thread.isDaemon() + ")");
        });

        long end = System.currentTimeMillis();
        System.out.println("查询多维表数据，插入数据库，总耗时：" + (end - begin)/1000 + "s");

        // 先强制退出
        System.exit(0);
    }


    /**
     * 将 FEISHU_COLUMNS 和 TABLE_COLUMNS 映射成 Map<飞书字段名, 数据库字段名>
     */
    public static Map<String, String> buildColumnMapping() {
        if (FEISHU_COLUMNS.length != TABLE_COLUMNS.length) {
            throw new IllegalStateException("FEISHU_COLUMNS 和 TABLE_COLUMNS 长度不一致！");
        }

        Map<String, String> columnMapping = new HashMap<>();
        for (int i = 0; i < FEISHU_COLUMNS.length; i++) {
            columnMapping.put(FEISHU_COLUMNS[i], TABLE_COLUMNS[i]);
        }
        return columnMapping;
    }

    /**
     *
     * @param monitorTables
     * @return
     */
    public static List<String> findDuplicateRecordIdsToDelete(List<MonitorTable> monitorTables) throws JsonProcessingException {
        // 1. 按三个主键分组
        Map<MonitorTable, List<MonitorTable>> groupedByKeys = monitorTables.stream()
                .collect(Collectors.groupingBy(
                        table -> new MonitorTable(// 要创建只有这三个参数的构造函数
                                table.getMonitor_date(),
                                table.getMonitor_accounting_date(),
                                table.getQuality_indicator_code()
                        )
                ));

        // 2. 收集需要删除的record_id（每组中除最新记录外的所有记录）
        List<String> recordIdsToDelete = new ArrayList<>();

        for (List<MonitorTable> group : groupedByKeys.values()) {
            if (group.size() > 1) {
                // 按__etl_insert_time__倒序排序
                group.sort((o1, o2) -> {
                    if (o1.get__etl_insert_time__() == null && o2.get__etl_insert_time__() == null) {
                        return 0;
                    }
                    if (o1.get__etl_insert_time__() == null) {//null为最小，会被优先删除
                        return 1;
                    }
                    if (o2.get__etl_insert_time__() == null) {
                        return -1;
                    }
                    return o2.get__etl_insert_time__().doubleValue() > o1.get__etl_insert_time__().doubleValue() ? 1 : -1;
                });

                // 跳过第一个（最新的），收集其余record_id
                for (int i = 1; i < group.size(); i++) {
                    recordIdsToDelete.add(group.get(i).getRecord_id());
                }
            }
        }
        // 地址
//        System.out.println("recordIdsToDelete：" + recordIdsToDelete.toArray().toString());
        ObjectMapper objectMapper = new ObjectMapper();
        String toDeleteIds = objectMapper.writeValueAsString(recordIdsToDelete);
        System.out.println("待删除条数："+recordIdsToDelete.size()+"\n"+"toDeleteIds ---》" + toDeleteIds);

        return recordIdsToDelete;
    }

    /**
     * 从飞书字段数据中提取值
     */
    private static Object parseValue(Map<String,Object> fields, String fieldName) {
        // 为了匹配get(fieldName)返回的数据类型，将 Map<String, Object> 转换为 JSONObject，确保后续 get() 返回的是 Fastjson 的 JSONObject 或 JSONArray，而不是普通的 Map 或 List。
        JSONObject jsonFields = (JSONObject) JSONObject.toJSON(fields);

        Object fieldValue = jsonFields.get(fieldName);
//        System.out.println("打印：fieldValue type: " + fieldValue.getClass());

        // 处理不同类型的字段值
        if (fieldValue instanceof JSONObject) {
            // 对象（如：公式：指标编码）：{type=1.0, value=[{text=FES_MQ_LBU_0048, type=text}]}
            JSONObject complexField = (JSONObject) fieldValue;
            if (complexField.containsKey("value")) {
                JSONArray valueArray = complexField.getJSONArray("value");
                if (valueArray != null && !valueArray.isEmpty()) {
                    return valueArray.getJSONObject(0).getString("text");
                }
            }
        } else if (fieldValue instanceof JSONArray) {
            // 对象数组（如：文本，人员）
            // [{text=系统来源规范性, type=text}]
            // [{avatar_url=https://s1-imfile.feishucdn.com/static-resource/v1/420db1f9-a78b-42e0-8cd3-c79dbf707f1g~?image_size=72x72&cut_type=default-face&quality=&format=jpeg&sticker_format=.webp, email=zt16598@ztn.com, en_name=蒙之桂, id=ou_937629d9ff4939b82696b5f81dbd295e, name=蒙之桂}]
            JSONArray array = (JSONArray) fieldValue;
            if (array != null && !array.isEmpty()) {
                Object firstItem = array.get(0);
                if (firstItem instanceof JSONObject) {
                    return ((JSONObject) firstItem).getString("text");
                } else if (firstItem instanceof String) {
                    return firstItem;
                }
            }
        } else if (fieldValue instanceof String) {
            // 简单字符串字段（如业务环节）
            return fieldValue;
        } else if (fieldValue instanceof Number) {
            // 简单字符串字段（如：日期，开发开始时间）
            // 1. 将 Double 转换为 long（避免浮点数精度问题）
            long timestamp = ((Number) fieldValue).longValue();
            // 2. 转换为 Instant（时间戳 → Instant）
            Instant instant = Instant.ofEpochMilli(timestamp);
            // 3. 转换为 LocalDate（指定时区，如系统默认时区）
            LocalDate date = instant.atZone(ZoneId.systemDefault()).toLocalDate();
            // 4. 格式化为 "yyyy-MM-dd"
            DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");
            String formattedDate = date.format(formatter);
            return formattedDate;
        }
        return null;

    }


    /**
     * 构建插入SQL语句
     */
    private static String buildInsertSql() {
        StringBuilder sql = new StringBuilder("INSERT INTO " + DB_NAME + "." + TABLE_NAME + "(");

        // 添加所有列名
        for (int i = 0; i < TABLE_COLUMNS.length; i++) {
            sql.append(TABLE_COLUMNS[i]);
            if (i < TABLE_COLUMNS.length - 1) {
                sql.append(", ");
            }
        }

        sql.append(") VALUES (");

        // 添加参数占位符
        for (int i = 0; i < TABLE_COLUMNS.length; i++) {
            sql.append("?");
            if (i < TABLE_COLUMNS.length - 1) {
                sql.append(", ");
            }
        }

        sql.append(")");

        System.out.println("执行SQL：" + sql.toString());
        return sql.toString();
    }
}
