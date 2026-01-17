package ztn.monitor.multi_table_crud;

/**
 * ClassName: FeishuTableDataImporter
 * Package: ztn.monitor.utils
 * Description: 【查询飞书多维表格，写入到数据库。】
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
import org.apache.commons.cli.*;
import org.apache.log4j.Logger;
import ztn.monitor.pojo.Contant;
import ztn.monitor.pojo.Indicators;
import ztn.monitor.pojo.IndicatorsStr;
import ztn.monitor.utils.FeishuUtil;

import java.lang.reflect.Field;
import java.sql.*;
import java.text.SimpleDateFormat;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.Date;

public class SelectByConditionForInsert {

    // 添加日志记录器
    private static final Logger logger = Logger.getLogger(SelectByConditionForInsert.class);

    // 数据库连接配置
    private static final String DB_URL = "jdbc:mysql://10.192.112.95:9130/data_application_group_monitor";
    private static final String DB_USER = "dw_etl";
    private static final String DB_PASSWORD = "dw_etl_FES.2025";
    private static final String DB_NAME = "data_application_group_monitor";
    private static final String TABLE_NAME = "dws_audit_indicators_detial";

    public static final String TABLE_TOKEN = "GjZ7bebSZaxP4csVCSRcOpqGnJf";
    public static final String TABLE_ID = "tblQxPqJ2UTGDR7Y";

    // 固定的数据库表字段名（共34个）
    private static final String[] FEISHU_COLUMNS = {
            "指标自动编号","指标编码","record_id","指标中文名称","指标标准名称","指标定义","指标公式"
            ,"指标单位","监控阈值","数据核查范围","指标维度","指标频率属性","重要程度","指标状态","质量维度"
            ,"稽查BU","数据节点","财务节点","数据分类","业务环节","数据类型","指标提出人","指标关注人","指标口径编写人"
            ,"质量问题排查人","指标进度状态","开发等级","指标链路分类","对应需求链接","需求编号","备注","父记录"
            ,"开发人员","开发开始时间","开发结束时间","__etl_insert_time__"
    };

    private static final String[] TABLE_COLUMNS = {
            "indicator_auto_id","indicator_code","record_id","indicator_chinese_name","indicator_standard_name","indicator_definition"
            ,"indicator_formula","indicator_unit","monitoring_threshold","data_check_range","indicator_dimension","index_frequency_attribute"
            ,"importance_level","indicator_status","quality_dimension","check_bu","data_node","financial_node"
            ,"data_category","business_link","data_type","indicator_proposer","indicator_follower","indicator_writer"
            ,"quality_issue_investigator","indicator_progress_status","development_level","indicator_link_type","demand_link"
            ,"demand_id","remark","parent_record","developer","development_start_time","development_end_time","__etl_insert_time__"
    };

    // 中文字段-英文字段map映射
    private static final Map<String, String> colMap = buildColumnMapping();


    public static void main(String[] args) throws JsonProcessingException {
        System.out.println("开始执行，查询飞书多维表数据，插入数据库。。。");
        long begin = System.currentTimeMillis();
        JSONArray filterbody = new JSONArray();

        // 1. 解析命令行参数
        CommandLine cmd = parseCommandLineArgs(args);

        List list = null;
        if (cmd == null) {// 指令解析失败，或者没有参数？？
            System.out.println("Command line parsing failed。。。");
            // 条件map,传null，全表查询
            list = FeishuUtil.searchAppTable(Contant.APP_ID, Contant.APP_SECRET, TABLE_TOKEN, TABLE_ID, null, null);
        }else {
            // TODO : 条件查询（待优化）
            // 暂时 也不传条件
            list = FeishuUtil.searchAppTable(Contant.APP_ID, Contant.APP_SECRET, TABLE_TOKEN, TABLE_ID, null, null);
        }

        // 转换为数据库记录
        List<IndicatorsStr> records = parseFeishuDataNew(list);

        // 插入数据库
        batchInsertRecordsNew(records);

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
     * 解析飞书多维表数据【已废弃】
     */
    @Deprecated
    public static List<Indicators> parseFeishuData(List list) throws JsonProcessingException {
        List<Indicators> records = new ArrayList<>();

        for (Object o : list) {
            AppTableRecord recordMap = (AppTableRecord) o;
            // fieldsMap：每行数据的map
            Map<String, Object> fieldsMap = recordMap.getFields();

            String recordId = recordMap.getRecordId();

            // 创建记录并设置record_id
            Indicators record = new Indicators();
            record.setRecord_id(recordId);

            // 处理每个字段
            for (String column : FEISHU_COLUMNS) {
                if (column.equals("record_id")){
                    continue; // 已单独设置
                }
                if (fieldsMap.containsKey(column)) {
                    // 字段存在，获取值
//                    Object value = parseValue(fieldsMap, column);
                    String fieldValue = fieldsMap.get(column).toString();
                    record.setField(column, fieldValue);
                } else {
                    // 字段不存在，设为null
                    record.setField(column, null);
                }
            }

            records.add(record);

        }
        return records;
    }

    /**
     * 解析飞书多维表数据
     */
    public static List<IndicatorsStr> parseFeishuDataNew(List list) throws JsonProcessingException {
        List<IndicatorsStr> records = new ArrayList<>();

        for (Object o : list) {
            AppTableRecord recordMap = (AppTableRecord) o;
            // fieldsMap：每行数据的map
            Map<String, Object> fieldsMap = recordMap.getFields();

//            ObjectMapper objectMapper1 = new ObjectMapper();
//            String json_2 = objectMapper1.writeValueAsString(fieldsMap);
//            System.out.println("json_2：" + json_2);

            String recordId = recordMap.getRecordId();

            // 把中文字段的   key，转为英文字段属性，才能反修例恶化
            HashMap<String,Object> jsonMap = new HashMap<>();

            // 根据需求，处理每个字段
            try {
                for (String column : colMap.keySet()) {
                    if (column.equals("record_id")){
                        continue; // 已单独设置
                    }
                    if (fieldsMap.containsKey(column)) {
                        Object value = null ;
                        // 字段存在，获取值
                        if (column.equals("对应需求链接") || column.equals("指标提出人") || column.equals("指标关注人") || column.equals("质量问题排查人") || column.equals("开发人员")){// 人员：不做处理，保留完整json信息
                            value = fieldsMap.get(column);
                            // TODO：要转化为合格的json格式数据（冒号，双引号），不然starrocks，json类型的字段没办法解析
/*                            //对应需求链接：人员类型：不做处理，保留完整json信息：[{link=https://ztn.feishu.cn/wiki/KQiHw0xcKiShZDk7OULcuWQBnFe?sheet=SoNJdG, mentionType=Wiki, realMentionType=Sheet, text=稽核需求表, token=KQiHw0xcKiShZDk7OULcuWQBnFe, type=mention}]
//                            System.out.println(column+"：人员类型：不做处理，保留完整json信息：" + value);

//                            String str = String.valueOf(value);
                            //对应需求链接：人员类型：string：[{link=https://ztn.feishu.cn/wiki/KQiHw0xcKiShZDk7OULcuWQBnFe?sheet=SoNJdG, mentionType=Wiki, realMentionType=Sheet, text=稽核需求表, token=KQiHw0xcKiShZDk7OULcuWQBnFe, type=mention}]
//                            System.out.println(column+"：人员类型：string：" + str);

//                            ObjectMapper objectMapper = new ObjectMapper();
//                            value = objectMapper.writeValueAsString(fieldsMap.get(column));
                            //对应需求链接：人员类型：json：[{"link":"https://ztn.feishu.cn/wiki/KQiHw0xcKiShZDk7OULcuWQBnFe?sheet=SoNJdG","mentionType":"Wiki","realMentionType":"Sheet","text":"稽核需求表","token":"KQiHw0xcKiShZDk7OULcuWQBnFe","type":"mention"}]
//                            System.out.println(column+"：人员类型：json：" + json);

//                            String strJson = String.valueOf(json);
                            //对应需求链接：人员类型：string json：[{"link":"https://ztn.feishu.cn/wiki/KQiHw0xcKiShZDk7OULcuWQBnFe?sheet=SoNJdG","mentionType":"Wiki","realMentionType":"Sheet","text":"稽核需求表","token":"KQiHw0xcKiShZDk7OULcuWQBnFe","type":"mention"}]
//                            System.out.println(column+"：人员类型：string json：" + strJson);*/

                        }else {
                            value = parseValue(fieldsMap, column);
                        }

                        // 获取数据库字段名（通过 colMap 映射）
                        String dbFieldName = colMap.get(column);
                        // 使用反射赋值 【方案不行】
//                        setFieldValue(indicator, dbFieldName, value);
                        // 构建map
                        jsonMap.put(dbFieldName,value);
                    }
                }
            }catch (Exception e) {
                logger.error("填充 Indicators 对象失败", e);
                throw new RuntimeException("填充 Indicators 对象失败", e);
            }

            // TODO：优化：中文字段映射  【插入字段的时候，不用写死中文名了，直接 Indicators 对象调用get方法】
            // 1. 将 Map 转为 JSON 字符串
            ObjectMapper objectMapper = new ObjectMapper();
            String json = objectMapper.writeValueAsString(jsonMap);
//            System.out.println("json = " + json);

            IndicatorsStr indicatorsStr = null;
            try {
                // 2. 反序列化 JSON 到 Java 对象
                indicatorsStr = objectMapper.readValue(json, IndicatorsStr.class);
//                System.out.println("反序列化："+indicator.toString());
            }catch (Exception e) {
                logger.error("JSON反序列化失败，数据: " + json, e);
                e.printStackTrace();  // 打印详细错误
                // 检查是否是某个字段的问题
                JsonNode root = objectMapper.readTree(json);
                System.out.println("数据类型字段值: " + root.path("数据类型").asText());
            }
            indicatorsStr.setRecord_id(recordId);
            records.add(indicatorsStr);

        }
        return records;
    }

    /**
     * 使用反射动态赋值 【方案放弃】
     */
    @Deprecated
    private static void setFieldValue(Indicators indicators, String fieldName, Object value) throws Exception {
        SimpleDateFormat DATE_FORMAT = new SimpleDateFormat("yyyy-MM-dd");

        Field field;
        try {
            field = Indicators.class.getDeclaredField(fieldName);
        } catch (NoSuchFieldException e) {
            System.err.println("Indicators 类中没有字段：" + fieldName);
            return;
        }

        field.setAccessible(true); // 允许访问私有字段

        // 如果值为 null，直接赋值为 null
        if (value == null) {
            field.set(indicators, null);
            return;
        }

        // 根据字段类型处理
        Class<?> fieldType = field.getType();
        // String
        System.out.println("value 是其他类型: " + value.getClass().getName());

        // 1. 处理 String 类型
        if (fieldType == String.class) {
            field.set(indicators, value.toString());
        }
        // 2. 处理 Number 类型（如 development_start_time）
        else if (fieldType == Number.class) {
            if (value instanceof Number) {
                field.set(indicators, (Number) value);
            } else {
                // 尝试解析字符串为数字（如 "123" → 123）
                try {
                    field.set(indicators, Double.parseDouble(value.toString()));
                } catch (NumberFormatException e) {
                    System.err.println("无法将值转为 Number: " + value);
                }
            }
        }
        // 3. 处理 List<HashMap<String, Object>> 类型（如 indicator_auto_id）
        else if (fieldType == List.class) {
            // 检查泛型类型（实际项目中建议用 TypeReference 或检查运行时类型）
            if (value instanceof List) {
                field.set(indicators, value);
            } else if (value instanceof Map) {
                // 如果单个 Map 被传入，包装成 List
                // jdk 9+
//                List<Map<String, Object>> listValue = List.of((Map<String, Object>) value);
                // 使用传统的ArrayList创建列表
                List<Map<String, Object>> listValue = new ArrayList<>();
                listValue.add((Map<String, Object>) value);

                field.set(indicators, listValue);
            } else {
                System.err.println("无法将值转为 List<HashMap>: " + value);
            }
        }
        // 4. 处理 Object 类型（通用类型，直接赋值）
        else if (fieldType == Object.class) {
            field.set(indicators, value);
        }
        // 5. 处理 Date 类型（如果未来有 Date 字段）
        else if (fieldType == Date.class) {
            if (value instanceof String) {
                try {
                    field.set(indicators, DATE_FORMAT.parse((String) value));
                } catch (Exception e) {
                    System.err.println("日期解析失败: " + value);
                }
            } else if (value instanceof Number) {
                // 假设是时间戳（毫秒）
                field.set(indicators, new Date(((Number) value).longValue()));
            }
        }
        // 其他未知类型
        else {
            System.err.println("不支持的字段类型: " + fieldType + "，值: " + value);
        }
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
     * 批量插入记录到数据库 【废弃】 -- 写死，耦合太大
     */
    @Deprecated
    public static void batchInsertRecords(List<Indicators> records) {
        if (records == null || records.isEmpty()) {
            return;
        }

        String sql = buildInsertSql();

        try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
             PreparedStatement pstmt = conn.prepareStatement(sql)) {

            // 设置批量大小
            int batchSize = 100;
            int count = 0;

            for (Indicators record : records) {
                // 设置参数
                pstmt.setString(1, record.getFieldValues().get("指标自动编号") == null ? null : record.getFieldValues().get("指标自动编号").toString());
                pstmt.setString(2, record.getFieldValues().get("指标编码") == null ? null : record.getFieldValues().get("指标编码").toString());
                pstmt.setString(3, record.getRecord_id());
                pstmt.setString(4, record.getFieldValues().get("指标中文名称") == null ? null : record.getFieldValues().get("指标中文名称").toString());
                pstmt.setString(5, record.getFieldValues().get("指标标准名称") == null ? null : record.getFieldValues().get("指标标准名称").toString());
                pstmt.setString(6, record.getFieldValues().get("指标定义") == null ? null : record.getFieldValues().get("指标定义").toString());
                pstmt.setString(7, record.getFieldValues().get("指标公式") == null ? null : record.getFieldValues().get("指标公式").toString());
                pstmt.setString(8, record.getFieldValues().get("指标单位") == null ? null : record.getFieldValues().get("指标单位").toString());
                pstmt.setString(9, record.getFieldValues().get("监控阈值") == null ? null : record.getFieldValues().get("监控阈值").toString());
                pstmt.setString(10, record.getFieldValues().get("监控阈值") == null ? null : record.getFieldValues().get("数据核查范围").toString());
                pstmt.setString(11, record.getFieldValues().get("监控阈值") == null ? null : record.getFieldValues().get("指标维度").toString());
                pstmt.setString(12, record.getFieldValues().get("指标频率属性") == null ? null : record.getFieldValues().get("指标频率属性").toString());
                pstmt.setString(13, record.getFieldValues().get("重要程度") == null ? null : record.getFieldValues().get("重要程度").toString());
                pstmt.setString(14, record.getFieldValues().get("指标状态") == null ? null : record.getFieldValues().get("指标状态").toString());
                pstmt.setString(15, record.getFieldValues().get("质量维度") == null ? null : record.getFieldValues().get("质量维度").toString());
                pstmt.setString(16, record.getFieldValues().get("稽查BU") == null ? null : record.getFieldValues().get("稽查BU").toString());
                pstmt.setString(17, record.getFieldValues().get("数据节点") == null ? null : record.getFieldValues().get("数据节点").toString());
                pstmt.setString(18, record.getFieldValues().get("财务节点") == null ? null : record.getFieldValues().get("财务节点").toString());
                pstmt.setString(19, record.getFieldValues().get("数据分类") == null ? null : record.getFieldValues().get("数据分类").toString());
                pstmt.setString(20, record.getFieldValues().get("业务环节") == null ? null : record.getFieldValues().get("业务环节").toString());
                pstmt.setString(21, record.getFieldValues().get("数据类型") == null ? null : record.getFieldValues().get("数据类型").toString());
                pstmt.setString(22, record.getFieldValues().get("指标提出人") == null ? null : record.getFieldValues().get("指标提出人").toString());
                pstmt.setString(23, record.getFieldValues().get("指标关注人") == null ? null : record.getFieldValues().get("指标关注人").toString());
                pstmt.setString(24, record.getFieldValues().get("指标口径编写人") == null ? null : record.getFieldValues().get("指标口径编写人").toString());
                pstmt.setString(25, record.getFieldValues().get("质量问题排查人") == null ? null : record.getFieldValues().get("质量问题排查人").toString());
                pstmt.setString(26, record.getFieldValues().get("指标进度状态") == null ? null : record.getFieldValues().get("指标进度状态").toString());
                pstmt.setString(27, record.getFieldValues().get("开发等级") == null ? null : record.getFieldValues().get("开发等级").toString());
                pstmt.setString(28, record.getFieldValues().get("指标链路分类") == null ? null : record.getFieldValues().get("指标链路分类").toString());
                pstmt.setString(29, record.getFieldValues().get("对应需求链接") == null ? null : record.getFieldValues().get("对应需求链接").toString());
                pstmt.setString(30, record.getFieldValues().get("需求编号") == null ? null : record.getFieldValues().get("需求编号").toString());
                pstmt.setString(31, record.getFieldValues().get("备注") == null ? null : record.getFieldValues().get("备注").toString());
                pstmt.setString(32, record.getFieldValues().get("父记录") == null ? null : record.getFieldValues().get("父记录").toString());
                pstmt.setString(33, record.getFieldValues().get("开发人员") == null ? null : record.getFieldValues().get("开发人员").toString());
                pstmt.setString(34, record.getFieldValues().get("开发开始时间") == null ? null : record.getFieldValues().get("开发开始时间").toString());
                pstmt.setString(35, record.getFieldValues().get("开发结束时间") == null ? null : record.getFieldValues().get("开发结束时间").toString());

                pstmt.addBatch();
                count++;

                // 执行批量插入
                if (count % batchSize == 0 || count == records.size()) {
                    System.out.println("批量插入：" + count);
                    pstmt.executeBatch();
                }

            }
            conn.close();
            System.out.println("成功插入 " + records.size() + " 条记录");
        } catch (SQLException e) {
            e.printStackTrace();
        }
    }

    /**
     *
     * 批量插入记录到数据库
     */
    public static void batchInsertRecordsNew(List<IndicatorsStr> records) {
        if (records == null || records.isEmpty()) {
            return;
        }

        String sql = buildInsertSql();

        try (Connection conn = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
             PreparedStatement pstmt = conn.prepareStatement(sql)) {

            // 设置批量大小
            int batchSize = 300;
            int count = 0;

            for (IndicatorsStr record : records) {
                // 设置参数：.toString(),有可能汇报错空指针，因为有的值可能为空。
                pstmt.setString(1, String.valueOf(record.getIndicator_auto_id()));
                pstmt.setString(2, String.valueOf(record.getIndicator_code()));
                pstmt.setString(3, String.valueOf(record.getRecord_id())); // 即使返回 String，valueOf 也能处理
                pstmt.setString(4, String.valueOf(record.getIndicator_chinese_name()));
                pstmt.setString(5, String.valueOf(record.getIndicator_standard_name()));
                pstmt.setString(6, String.valueOf(record.getIndicator_definition()));
                pstmt.setString(7, String.valueOf(record.getIndicator_formula()));
                pstmt.setString(8, String.valueOf(record.getIndicator_unit()));
                pstmt.setString(9, String.valueOf(record.getMonitoring_threshold()));
                pstmt.setString(10, String.valueOf(record.getData_check_range()));
                pstmt.setString(11, String.valueOf(record.getIndicator_dimension()));
                pstmt.setString(12, String.valueOf(record.getIndex_frequency_attribute()));
                pstmt.setString(13, String.valueOf(record.getImportance_level()));
                pstmt.setString(14, String.valueOf(record.getIndicator_status()));
                pstmt.setString(15, String.valueOf(record.getQuality_dimension()));
                pstmt.setString(16, String.valueOf(record.getCheck_bu()));
                pstmt.setString(17, String.valueOf(record.getData_node()));
                pstmt.setString(18, String.valueOf(record.getFinancial_node()));
                pstmt.setString(19, String.valueOf(record.getData_category()));
                pstmt.setString(20, String.valueOf(record.getBusiness_link()));
                pstmt.setString(21, String.valueOf(record.getData_type()));
                //指标提出人
                // TODO：转换为正式的json格式的数据，便于starrocks中json类型的数据，解析，而不是解析失败，赋值为null。
                ObjectMapper objectMapper = new ObjectMapper();
                pstmt.setString(22, objectMapper.writeValueAsString(record.getIndicator_proposer()));
                //指标关注人
                pstmt.setString(23, objectMapper.writeValueAsString(record.getIndicator_follower()));
                pstmt.setString(24, String.valueOf(record.getIndicator_writer()));
                //质量问题排查人
                pstmt.setString(25, objectMapper.writeValueAsString(record.getQuality_issue_investigator()));
                pstmt.setString(26, String.valueOf(record.getIndicator_progress_status()));
                pstmt.setString(27, String.valueOf(record.getDevelopment_level()));
                pstmt.setString(28, String.valueOf(record.getIndicator_link_type()));
                //对应需求链接
                pstmt.setString(29, objectMapper.writeValueAsString(record.getDemand_link()));
                pstmt.setString(30, String.valueOf(record.getDemand_id()));
                pstmt.setString(31, String.valueOf(record.getRemark()));
                pstmt.setString(32, String.valueOf(record.getParent_record()));
                // 开发人员
                pstmt.setString(33, objectMapper.writeValueAsString(record.getDeveloper()));
                pstmt.setString(34, String.valueOf(record.getDevelopment_start_time()));
                pstmt.setString(35, String.valueOf(record.getDevelopment_end_time()));
                // 获取当前日期时间
                LocalDateTime now = LocalDateTime.now();
                // 定义格式化模式（yyyy-MM-dd HH:mm:ss）
                DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
                // 格式化日期时间
                String formattedDate = now.format(formatter);
                pstmt.setString(36, formattedDate);

                pstmt.addBatch();
                count++;

                // 执行批量插入
                if (count % batchSize == 0 || count == records.size()) {
                    System.out.println("批量插入：" + count);
                    logger.info("批量插入：" + count + " 条记录");
                    pstmt.executeBatch();
                }
            }
            conn.close();
            System.out.println("成功插入 " + records.size() + " 条记录");
            logger.info("成功插入 " + records.size() + " 条记录");
        } catch (SQLException e) {
            logger.error("数据库操作异常", e);
            e.printStackTrace();
            // 显示报错退出程序，在这里打印异常信息，没有上传到main方法，main后main的代码还会执行。。。
            System.exit(-1);
        } catch (JsonProcessingException e) {
            logger.error("JSON处理异常", e);
            throw new RuntimeException(e);
        }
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
        logger.info("执行SQL：" + sql.toString());
        return sql.toString();
    }

    /**
     * 解析命令行参数
     */
    private static CommandLine parseCommandLineArgs(String[] args) {
        Options options = new Options();
        options.addOption("condition_field", true, "条件字段");
        options.addOption("operator_sign", true, "比较运算法：is、isNot、contains、isGreater、isGreaterEqual、isLess、isLessEqual、like、in");
        options.addOption("condition_value", true, "");
//        options.addOption("db-query", true, "SQL query to execute");
//        options.addOption("feishu-token", true, "Feishu API access token");
//        options.addOption("feishu-table-id", true, "Feishu Table ID");

        CommandLineParser parser = new BasicParser();
        try {
            return parser.parse(options, args);
        } catch (ParseException e) {
            System.err.println("Command line parsing failed: " + e.getMessage());
            HelpFormatter formatter = new HelpFormatter();
            formatter.printHelp("java -jar InsertRecordToMultiTable.jar", options);
            return null;
        }
    }

}
