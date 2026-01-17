import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.gson.JsonArray;
import com.lark.oapi.service.bitable.v1.model.AppTableRecord;
import org.junit.Test;
import ztn.monitor.utils.FeishuUtil;
import ztn.monitor.utils.JDBCUtil;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;

/**
 * ClassName: MyTest02
 * Package: PACKAGE_NAME
 * Description:
 *
 * @Author zt25764
 * @Create 2025/7/15 下午8:54
 * @Version 1.0
 */
public class MyTest {

    /**
     * 条件查询接口
     */
/*    @Test
    public void testSearch() {
        System.out.println("测试条件查询接口。。。。。");
        long begin = System.currentTimeMillis();
        // JSONArray是list集合，存放都是，一个个条件map
        JSONArray filterbody = new JSONArray();
        // JSONObject是 map的子类，用来封装条件map
        JSONObject obj = new JSONObject();
//        obj.put("fieldName", "最后更新时间");
//        obj.put("operator", "isGreater");
//        List<String> values = new ArrayList();
//        values.add("ExactDate");
//        values.add("1724652094000"); // 2024-08-26 14:01:34
//        obj.put("value", values);
//        filterbody.add(obj);
        obj.put("fieldName", "指标编码");
        obj.put("operator", "is");
        List<String> values = new ArrayList();
        values.add("FES_MQ_LBU_0001"); // 2024-08-26 14:01:34
        obj.put("value", values);
        filterbody.add(obj);
        List list = FeishuUtil.searchAppTable("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "MKqgbwfl1aITmes3pQFcrTZwnOe", "tblJkzkmuJbFuYki", filterbody, null);
//        System.out.println("查询结果：" + list.toArray().toString());
        for (Object o : list) {
            AppTableRecord record = (AppTableRecord) o;
            Map<String, Object> fieldsMap = record.getFields();
            String recordId = record.getRecordId();
            System.out.println("该条记录的record_id：" + recordId);
            // 遍历map
            Set<String> keySet = fieldsMap.keySet();
            Iterator<String> iterator = keySet.iterator();
            while (iterator.hasNext()) {
                String key = iterator.next();
                System.out.println(key + "  --->  " + fieldsMap.get(key));
            }
            System.out.println("\n*********************************\n");
        }
        long end = System.currentTimeMillis();
        System.out.println("无条件查询总耗时：" + (end - begin)/1000 + "s");
    }*/

    /**
     * 无条件查询接口
     */
/*    @Test
    public void testSerachWithinCondition() {
        System.out.println("测试无条件查询接口。。。。。。");
        long begin = System.currentTimeMillis();

        List list = FeishuUtil.searchAppTable("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblVKfOLrxqCzm8R", null, null);
        for (Object o : list) {
            AppTableRecord record = (AppTableRecord) o;
            Map<String, Object> fieldsMap = record.getFields();
            String recordId = record.getRecordId();
            System.out.println("该条记录的record_id：" + recordId);
            // 遍历map
            Set<String> keySet = fieldsMap.keySet();
            Iterator<String> iterator = keySet.iterator();
            while (iterator.hasNext()) {
                String key = iterator.next();
                System.out.println(key + "  --->  " + fieldsMap.get(key));
            }
            System.out.println("\n*********************************\n");
        }
        long end = System.currentTimeMillis();
        System.out.println("条件查询总耗时：" + (end - begin)/1000 + "s");
    }*/

    /**
     * 批量删除接口
     */
/*    @Test
    public void testBatchDelete() {
        System.out.println("测试批量删除接口。。。。。。");
        long begin = System.currentTimeMillis();
//        String[] recordIds = new String[]{"recumxdXnDzIva","recumxdXnDH4Kl","recumxdXnDwXYG"};
//        FeishuUtil.deleteBatchAppTable("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblVKfOLrxqCzm8R",recordIds);

        FeishuUtil.deleteBatchAppTable("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblqBaQKettBOZxd", null);

        long end = System.currentTimeMillis();
        System.out.println("批量删除总耗时：" + (end - begin)/1000 + "s");
    }*/

    /**
     * 批量新增接口 【 T+1多维表】
     */
/*    @Test
    public void testBatchAdd() {
        System.out.println("测试新增接口。。。。。。");

        long begin = System.currentTimeMillis();

        // 查询mysql数据库，获得数据，封装为map数组
        List<HashMap<String, Object>> mapList = new ArrayList<>();

        Connection conn = null;
        PreparedStatement pstmt = null;
        try {
            conn = JDBCUtil.getConnection();
            // 筛选。查询mysql中record_id为null的新数据，进行插入。
            String querySQL = "select * from bigdata_data.ods_t1_job_status_detail where record_id is null";
            pstmt = (PreparedStatement) conn.prepareStatement(querySQL);
        } catch (SQLException e) {
            e.printStackTrace();
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }
        // 执行sql
        try {
            ResultSet rs = pstmt.executeQuery();
            // HashMap<String, Object> map = new HashMap<>(); 这样记录的内容都是最后一条数据。
            boolean hasData = rs.next();

            if (hasData) {
                do {
                    HashMap<String, Object> map = new HashMap<>();

                    map.put("作业名称", rs.getString("jobname"));
                    map.put("hdfs路径", rs.getString("hdfs_datapath"));
                    map.put("hdfs标签路径", rs.getString("hdfs_flagpath"));
                    map.put("数据最新时区", rs.getString("data_last_datetimehour"));
                    map.put("ddl最新时区", rs.getString("ddl_last_datetimehour"));
                    map.put("最新写入贴源层时区(dataload)", rs.getString("writetoods_last_datetimehour"));
                    map.put("监控时间", rs.getString("update_time"));
                    System.out.println("mysql记录："
                            + map.get("作业名称")
                            + "\t" + map.get("hdfs路径")
                            + "\t" + map.get("hdfs标签路径")
                            + "\t" + map.get("数据最新时区")
                            + "\t" + map.get("ddl最新时区")
                            + "\t" + map.get("最新写入贴源层时区(dataload)"));
                    mapList.add(map);
                } while (rs.next());
                System.out.println("打印：mapList:" + mapList.toArray().toString());

                // 传入封装好的数据，调用批量新增接口
                List result = FeishuUtil.addBatchAppTable("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblqBaQKettBOZxd", mapList);
                System.out.println("批量新增成功，准备回溯......");
                // TODO：拿到的 record_id 再插入数据库
                try {
                    conn.setAutoCommit(false);
                    String updateSQL = "update bigdata_data.ods_t1_job_status_detail set record_id = ? where jobname = ?";
                    pstmt = (PreparedStatement) conn.prepareStatement(updateSQL);

                } catch (SQLException e) {
                    e.printStackTrace();
                }
                for (Object o : result) {
                    AppTableRecord record = (AppTableRecord) o;
                    Map<String, Object> fieldsMap = record.getFields();
                    String jobName = (String) fieldsMap.get("作业名称");
                    String recordId = record.getRecordId();
                    System.out.println("对应关系：" + recordId + "  --->  " + jobName);
                    try {
                        pstmt.setString(1, recordId);
                        pstmt.setString(2, jobName);

                        pstmt.addBatch();
                    } catch (SQLException e) {
                        e.printStackTrace();
                    }
                }
                try {
                    System.out.println("\n***************** 将record_id 插入数据库 ***************\n");
                    pstmt.executeBatch();
                    conn.commit();
                } catch (SQLException e) {
                    e.printStackTrace();
                }
                // 关闭资源
                JDBCUtil.close(pstmt, conn);
            }else {
                System.out.println("mysql表没有 record_id 为null的新增记录，多维表不进行数据插入......");
                return;
            }
        } catch (SQLException e) {
            e.printStackTrace();
        }

        long end = System.currentTimeMillis();
        System.out.println("批量插入总耗时：" + (end - begin)/1000 + "s");

    }*/

    /**
     * 批量修改接口
     */
/*    @Test
    public void testBatchUpdate() {
        System.out.println("测试批量修改接口。。。。。。");

        long begin = System.currentTimeMillis();
        // 查询mysql数据库，获得数据，封装为map
        HashMap<String, HashMap<String, Object>> maps = new HashMap<>();

        Connection conn = null;
        PreparedStatement pstmt = null;
        try {
            conn = JDBCUtil.getConnection();
            // 筛选。查询mysql中record_id 不为空的老数据，进行更新。
            String querySQL = "select * from bigdata_data.ods_t1_job_status_detail where record_id is not null";
            pstmt = (PreparedStatement) conn.prepareStatement(querySQL);
        } catch (SQLException e) {
            e.printStackTrace();
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }
        // 执行sql
        try {
            ResultSet rs = pstmt.executeQuery();
            // HashMap<String, Object> map = new HashMap<>(); // 这样记录的内容都是最后一条数据。
            boolean hasData = rs.next();

            if (hasData) {
                do {
                    // 构造maps
                    HashMap<String,Object> map = new HashMap<>();

                    map.put("作业名称", rs.getString("jobname"));
                    map.put("hdfs路径", rs.getString("hdfs_datapath"));
                    map.put("hdfs标签路径", rs.getString("hdfs_flagpath"));
                    map.put("数据最新时区", rs.getString("data_last_datetimehour"));
                    map.put("ddl最新时区", rs.getString("ddl_last_datetimehour"));
                    map.put("最新写入贴源层时区(dataload)", rs.getString("writetoods_last_datetimehour"));
                    map.put("监控时间", rs.getString("update_time"));

                    System.out.println("mysql记录："
                            + "record_id：" + rs.getString("record_id")
                            + "\t" + map.get("作业名称")
                            + "\t" + map.get("hdfs路径")
                            + "\t" + map.get("hdfs标签路径")
                            + "\t" + map.get("数据最新时区")
                            + "\t" + map.get("ddl最新时区")
                            + "\t" + map.get("最新写入贴源层时区(dataload)"));

                    maps.put(rs.getString("record_id"),map);

                } while (rs.next());

                // 传入封装好的数据，调用批量修改接口
                FeishuUtil.updateBatchAppTable("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblqBaQKettBOZxd", maps);
            } else {
                System.out.println("mysql表没有record_id，多维表不进行数据更新......");
                return;
            }
        } catch (SQLException e) {
            e.printStackTrace();
        }

        long end = System.currentTimeMillis();
        System.out.println("批量更新总耗时：" + (end - begin)/1000 + "s");
    }*/


    /**
     * 拉取数据，拿到job_name，取两张基础表的延迟信息。
     */
/*    @Test
    public void testAdd(){
        System.out.println("全量同步mysql数据，到最终监控表。。。。。。");

        long begin = System.currentTimeMillis();

        // 查询mysql数据库，获得数据，封装为map数组
        List<HashMap<String, Object>> mapList = new ArrayList<>();

        Connection conn = null;
        PreparedStatement pstmt = null;
        try {
            conn = JDBCUtil.getConnection();
            // 筛选。查询mysql中record_id为null的新数据，进行插入。存在的进行更新。
            String querySQL = "select * from bigdata_data.ods_t1_monitor_result";
            pstmt = (PreparedStatement) conn.prepareStatement(querySQL);
        } catch (SQLException e) {
            e.printStackTrace();
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }
        // 执行sql
        try {
            ResultSet rs = pstmt.executeQuery();
            // HashMap<String, Object> map = new HashMap<>(); 这样记录的内容都是最后一条数据。
            boolean hasData = rs.next();

            if (hasData) {
                do {
                    HashMap<String, Object> map = new HashMap<>();

                    map.put("整库作业名", rs.getString("ods_jobname"));
                    map.put("flink集群", rs.getString("flink_cluster"));
                    map.put("flink作业名", rs.getString("flink_jobname"));
                    map.put("cdc作业状态", rs.getString("flink_status"));
                    map.put("cdc延迟时间", rs.getString("currentFetchEventTimeLag"));
                    map.put("cdc监控时间", rs.getString("flink_monitor_update_time"));
                    map.put("整库hdfs标签目录", rs.getString("hdfs_flagpath"));
                    map.put("ddl_时区", rs.getString("ddl_last_datetimehour"));
                    map.put("写入贴源层_时区", rs.getString("writetoods_last_datetimehour"));
                    map.put("T1监控时间", rs.getString("t1_update_time"));
                    map.put("是否延迟", rs.getString("is_delay"));
                    map.put("整体延迟时长", rs.getBigDecimal("delay_long_time"));

                    System.out.println("mysql记录："
                            + map.get("整库作业名")
                            + "\t" + map.get("flink集群")
                            + "\t" + map.get("flink作业名")
                            + "\t" + map.get("cdc作业状态")
                            + "\t" + map.get("cdc延迟时间")
                            + "\t" + map.get("cdc监控时间")
                            + "\t" + map.get("整库hdfs标签目录")
                            + "\t" + map.get("ddl_时区")
                            + "\t" + map.get("写入贴源层_时区")
                            + "\t" + map.get("T1监控时间")
                            + "\t" + map.get("是否延迟")
                            + "\t" + map.get("整体延迟时长"));
                    mapList.add(map);
                } while (rs.next());
                System.out.println("打印：mapList:" + mapList.toArray().toString());

                // 传入封装好的数据，调用批量新增接口
                List result = FeishuUtil.addBatchAppTable("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblej8e4dvMmd2zv", mapList);
                System.out.println("批量新增成功，准备回溯......");
                // TODO：拿到的 record_id 再插入数据库
                try {
                    conn.setAutoCommit(false);
                    String updateSQL = "insert into bigdata_data.ods_t1_monitor_result_ref_test(ods_jobname,record_id) values (?,?) on duplicate key update record_id = values(record_id)";
                    pstmt = (PreparedStatement) conn.prepareStatement(updateSQL);

                } catch (SQLException e) {
                    e.printStackTrace();
                }
                for (Object o : result) {
                    AppTableRecord record = (AppTableRecord) o;
                    Map<String, Object> fieldsMap = record.getFields();
                    String odsJobName = (String) fieldsMap.get("整库作业名");
                    String recordId = record.getRecordId();
                    System.out.println("对应关系：" + recordId + "  --->  " + odsJobName);
                    try {
                        pstmt.setString(1, odsJobName);
                        pstmt.setString(2, recordId);

                        pstmt.addBatch();
                    } catch (SQLException e) {
                        e.printStackTrace();
                    }
                }
                try {
                    System.out.println("\n***************** 将record_id 插入数据库 ***************\n");
                    pstmt.executeBatch();
                    conn.commit();
                } catch (SQLException e) {
                    e.printStackTrace();
                }
                // 关闭资源
                JDBCUtil.close(pstmt, conn);
            }else {
                System.out.println("mysql表没有 record_id 为null的新增记录，多维表不进行数据插入......");
                return;
            }
        } catch (SQLException e) {
            e.printStackTrace();
        }

        long end = System.currentTimeMillis();
        System.out.println("批量插入总耗时：" + (end - begin)/1000 + "s");


    }*/

    @Test
    public void test(){
        String updateSQL = "update bigdata_data.ods_t1_job_status_detail"
                + "set record_id = ?"
                + " where jobname = ?";
        System.out.println(updateSQL);

        int i = 0;
        int k = 0;
        for (int j = 0; j < 10; j++) {
            i = i++;
            System.out.println(i);
            k += 1;
            System.out.println(k);
        }
    }



    @Test
    public void test2() throws JsonProcessingException {

        long timestampMs = 1756742400000L; // 毫秒时间戳


        // 1. 转换为 Instant（时间戳 → Instant）
        Instant instant = Instant.ofEpochMilli(timestampMs);
        // 2. 转换为 LocalDateTime（指定时区，如系统默认时区）
        LocalDateTime dateTime = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
        // 3. 定义目标格式（yyyy-MM-dd）
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");
        // 4. 格式化为字符串
        String formattedDate = dateTime.format(formatter);

        System.out.println(formattedDate); // 输出：2025-09-02



        String str = "1756742400000";
        Long l = Long.parseLong(str); // 毫秒时间戳

        System.out.println("类型"+l.getClass().getName());

        // 1. 转换为 Instant（时间戳 → Instant）
        Instant instant2 = Instant.ofEpochMilli(l);
        // 2. 转换为 LocalDateTime（指定时区，如系统默认时区）
        LocalDateTime dateTime2 = LocalDateTime.ofInstant(instant2, ZoneId.systemDefault());
        // 3. 定义目标格式（yyyy-MM-dd）
        DateTimeFormatter formatter2 = DateTimeFormatter.ofPattern("yyyy-MM-dd");
        // 4. 格式化为字符串
        String formattedDate2 = dateTime2.format(formatter2);

        System.out.println(formattedDate2); // 输出：2025-09-02


        Double dol = Double.parseDouble(str);

    }


    @Test
    public void test3() throws JsonProcessingException {
        Double timestampMillis = 1748937600000.0; // 示例：2025-06-01 的毫秒时间戳

        // 1. 将 Double 转换为 long（避免浮点数精度问题）
        long timestamp = timestampMillis.longValue();

        // 2. 转换为 Instant（时间戳 → Instant）
        Instant instant = Instant.ofEpochMilli(timestamp);

        // 3. 转换为 LocalDate（指定时区，如系统默认时区）
        LocalDate date = instant.atZone(ZoneId.systemDefault()).toLocalDate();

        // 4. 格式化为 "yyyy-MM-dd"
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");
        String formattedDate = date.format(formatter);

        System.out.println(formattedDate); // 输出：2025-06-01
    }


    @Test
    public void testJsonArray(){
        System.out.println("测试JsonArray数组。。。");

//        String jsonArr = "[\"Java\", 2025, true, {\"name\": \"JSONArray\"}]";
//
//        JSONArray jsonArray = new JSONArray();
//        jsonArray.


    }

    @Test
    public void testCompareObject(){
        System.out.println("比较Number对象、List<HashMap<String,Object>>...");


        Number monitor_date = 1748937600000.0;
        Number monitor_date2 = 1748937600000.0;
        // 比较Number对象
        if (Objects.equals(monitor_date, monitor_date2)) {
            System.out.println("monitor_date = monitor_date2....");
        }else {
            System.out.println("monitor_date 不等 monitor_date2....");
        }

        // 比较复杂的List
        List<HashMap<String,Object>> monitor_accounting_date = null ;
        List<HashMap<String,Object>> monitor_accounting_date2 = null ;

//        if (compareComplexLists(monitor_accounting_date,monitor_accounting_date)) {
//            System.out.println("....");
//        }





    }

}
