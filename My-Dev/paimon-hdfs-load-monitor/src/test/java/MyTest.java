import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.Test;
import ztn.hdfsLoadMonitor.utils.HDFSUtil;
import ztn.hdfsLoadMonitor.utils.JDBCUtil;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.LocalDateTime;
import java.util.*;

/**
 * ClassName: MyTest
 * Package: PACKAGE_NAME
 * Description:
 *
 * @Author 尚硅谷-宋红康
 * @Create 2024/8/13 13:26
 * @Version 1.0
 */
public class MyTest {
    @Test
    public void testudf(){
        String str = "true";
        if (str.equals("true")){
            System.out.println("your input is true。");
        }else
            System.out.println("your input is not true,please input true!");
    }
    @Test
    public void testFileSystem() throws IOException {
        System.out.println("开始测试：org.apache.hadoop.fs.FileSystem......");
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "hdfs://zthdp");
        FileSystem fs = HDFSUtil.getFileSystem(conf); //异常处理
        // 1、FileSystem.getCanonicalServiceName()：获取该文件系统的规范服务名称
        // ha-hdfs:zthdp
        String nameservice = fs.getCanonicalServiceName().split(":")[1];

        System.out.println(nameservice + "FileSystem.getCanonicalServiceName()：" + fs.getCanonicalServiceName());
        Path path = new Path("hdfs://zthdp/cdchdfs/ods_fbu_eld_fbg_eld/dt=2024-08-09_14");
        // 2、fs.exists()
        boolean loadFlag = fs.exists(new Path(path.toString() + "/_load"));
        System.out.println("是否包含_load文件：" + loadFlag);

        FileStatus[] files = HDFSUtil.getTimePartitionList(fs, path);
        for (FileStatus file : files) {
            System.out.println(file.getPath());
            //  path最后一个/后的名称
            System.out.println(file.getPath().getName());
        }

    }

    @Test
    public void testComparator() throws IOException {
        /*List<String> list = new ArrayList<>();
        list.add("banana");
        list.add("apple");
        list.add("orange");
        System.out.println("排序前："+list);
        Collections.sort(list, new Comparator<String>() {
            @Override
            public int compare(String o1, String o2) {
                // o1大于o2,把o1排o2后面
                return o1.compareTo(o2); // 默认的字符串比较
            }
        });
        System.out.println("排序后："+list);

        // 或者使用 Lambda 表达式
        Collections.sort(list, (o1, o2) -> o1.compareTo(o2));*/

        System.out.println("开始测试：ztn.hdfsLoadMonitor.utils.HDFSUtil.sortTimePartition......");
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "hdfs://ztbihdp");
        FileSystem fs = HDFSUtil.getFileSystem(conf); //异常处理
//        Path path = new Path("hdfs://ztbihdp/paimon_flag/zt25764_test_db");
        Path path = new Path("/paimon_flag/zt25764_test_db");
        FileStatus[] files = HDFSUtil.getTimePartitionList(fs, path);
        // hdfs上分区排列顺序
        System.out.println("分区路径反转前的顺序：");
        for (int i = 0; i < files.length; i++) {
            FileStatus file = files[i];
            System.out.println("反转前路径：" + file.getPath() + "\t分区名：" + file.getPath().getName());
        }
        // 倒序
        HDFSUtil.sortTimePartition(files, true);
        // 倒序后的分区排列
        System.out.println("\n分区路径反转后的顺序：");
        for (FileStatus file : files) {
            System.out.println("反转后路径：" + file.getPath() + "\t分区名：" + file.getPath().getName());
        }
    }

    @Test
    public void testGetMaxModify() throws IOException, ParseException {
        System.out.println("开始测试：ztn.hdfsLoadMonitor.utils.HDFSUtil.getMaxModifyTime......");

        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "hdfs://ztbihdp");
        FileSystem fs = HDFSUtil.getFileSystem(conf); //异常处理
        Path path = new Path("/paimon_flag/zt25764_test_db");
        FileStatus[] files = HDFSUtil.getTimePartitionList(fs, path);

        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        for (int i = 0; i < files.length; i++) {
            //判断dt=2024-08-09_14等，是否是文件夹
            FileStatus file = files[i];
            Path path1 = file.getPath();
            System.out.println("分区路径为：" + path1 + "\t分区名称为：" + path1.getName());
            if (file.isDirectory()) {
                FileStatus[] files2 = HDFSUtil.getTimePartitionList(fs, path1);
                Long maxModifyTime = HDFSUtil.getMaxModifyTime(files2);
                if (maxModifyTime == 0) {
                    System.out.println(path1 + "：该时间分区的文件并没有被修改，或文件夹中没有文件");
                    continue;
                }
                System.out.println("该分区文件中最大修改时间：" + maxModifyTime);
                Date maxDate = new Date(maxModifyTime);
                System.out.println("最大修改时间转为Date类型：" + maxDate);//Fri Aug 09 15:24:10 CST 2024
                if (maxDate.compareTo(sdf.parse("2024-08-12 06:00:00")) > 0) {
                    System.out.println(path1.getName() + ",该分区文件中最大修改时间：" + "\t\t\t" + sdf.format(maxDate));

                }
            }
        }

    }

    @Test
    public void test() {
        String dt = "";
        String[] strs = {"_load_doing", "dt=2024-04-23_22", "dt=2024-04-23_23", "dt=2024-04-24_00"};
        for (int i = 0; i < strs.length; i++) {
            try {
                dt = strs[i].split("dt=")[1];
            } catch (Exception e) {
                // 1
                System.out.println(e.getMessage());
                //只能是dt=2024-08-12_09命名的文件夹，不然报错
                System.out.println(">>>>" + "\terror");
                break;
//                continue;

            }
            System.out.println(dt);
        }

    }

    /**
     * map遍历
     */
    @Test
    public void test1() {
        HashMap<String, String> map = new HashMap<>();
        map.put("1", "zhangsan");
        map.put("2", "lisi");

        Set<Map.Entry<String, String>> entries = map.entrySet();
        Iterator<Map.Entry<String, String>> iterator = entries.iterator();
        while (iterator.hasNext()) {
            Map.Entry<String, String> entry = iterator.next();
            System.out.println(entry.getKey() + "----->" + entry.getValue());
        }

        System.out.println();
        map.put("1", "wangwu");
        Set<Map.Entry<String, String>> entries1 = map.entrySet();
        Iterator<Map.Entry<String, String>> iterator1 = entries1.iterator();
        while (iterator1.hasNext()) {
            Map.Entry<String, String> entry = iterator1.next();
            System.out.println(entry.getKey() + "----->" + entry.getValue());
        }
    }

    @Test
    public void test2() {//不同的for，是不同的作用于，里面的变量可重名
        for (int i = 0; i < 5; i++) {
            String str = i + "";
            System.out.println(str);
        }
        for (int i = 0; i < 5; i++) {
            String str = i + "";
            System.out.println(">>>" + str);
        }

    }

    @Test
    public void test3() {
        HashMap<String, String> map = new HashMap<>();
        map.put("1111", "zhangsan");
        map.put("2222", "lisi");

        if (map.keySet().contains("11")) {
            System.out.println("true");
        } else System.out.println("false");

        if (map.keySet().contains(("11" + "11"))) {
            System.out.println("true");
        } else System.out.println("false");
    }

    @Test
    public void test4() {
        String str = "hdfs://ztbihdp/cdcpaimon/binlog_to_paimon__ods_fbu_gc_fps_task_msg";
        System.out.println(str.split("/")[4]);
        String paimonFlagPath = str.replace("cdcpaimon", "paimon_flag");
        System.out.println(paimonFlagPath);
        //判断字符串，已ods_开头,以.db结尾
        String s = str.split("/")[4];
        boolean isStartsWith = s.startsWith("binlog_to_paimon__");
        boolean isEndsWith = s.endsWith("_msg");
        System.out.println(isStartsWith + " ----> " + isEndsWith);

        String s1 = new String("ods_lbu_fsp_lbu_1.db");
        // java中的正则表达式
        boolean boo = s1.matches("^ods_.*\\.db$");
        System.out.println(boo);


    }

    @Test
    public void test5() {
        LocalDateTime localDateTime = LocalDateTime.now();
        System.out.println(localDateTime);
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        Date date = new Date();
        String formatTime = sdf.format(date);
        System.out.println(formatTime);


    }

    @Test
    public void test6() {
        for (int i = 0; i < 5; i++) {
            String maxTime = "";
            String preFileName = "";
            for (int j = 0; j < 5; j++) {
                maxTime = j + "";
                if (j + 1 < 5) {
                    preFileName = j + 1 + "";
                } else preFileName = maxTime;
                break;
            }
            System.out.println(maxTime + "\t" + preFileName);
        }

    }


    @Test
    public void test7() {
        try {
            // 创建一个SimpleDateFormat对象，并设置日期格式
            SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.getDefault());
            // 将日期字符串转换为Date对象
//            Date date = sdf.parse("54672856-02-29 02:08:04.845");
            Date date = sdf.parse("54672864-02-29 09:49:24.535");
            // 将Date对象转换为时间戳
            long timestamp = date.getTime();
            System.out.println("时间戳：" + timestamp);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Test
    public void test8() {

        SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd_HH");
        String formattedDate = dateFormat.format(new Date());
        System.out.println(formattedDate);

        String dt = "2024-09-12_17";

        if (!formattedDate.equals(dt)) {
            System.out.println("需要计入needLoad中");

        } else {
            System.out.println("当前分区还在写，不被计入needLoad中");
        }

    }

    @Test
    public void testSet() {
        HashSet<String> set = new HashSet();

        set.add("a");
        set.add("a");
        set.add("b");

        String[] strs = set.toArray(new String[0]);

        if (strs[0] == "a") {
            System.out.println("清空，不录入。");
        } else
            System.out.println(Arrays.toString(strs));


        ArrayList<String> list = new ArrayList<>();

        list.add("a");
        list.add("a");
        list.add("b");

        String[] strs1 = list.toArray(new String[0]);

        System.out.println(Arrays.toString(strs1));

    }

    @Test
    public void test10() {
        HashSet set = new HashSet();
        set.add("apple");
        set.add("buanna");
        set.add("orange");
        set.add("pipile");

        System.out.println(Arrays.toString(set.toArray()));

        List<String> list = new ArrayList<>();

        list.add("abc");
        list.add("bde");
        list.add("cfg");

        System.out.println(Arrays.toString(list.toArray()));//不强转，直接输出

//        String[] strArray = (String[]) list.toArray(); // 强转失败，报错

//        System.out.println(strArray.toString());
    }

    @Test
    public void test11() {
        ArrayList<String> list = new ArrayList<>();
        String needLoadTmp = String.join(",", list);
        System.out.println(needLoadTmp);

        list.add("aaa");
        list.add("bbb");
        list.add("ccc");

        if (list.contains("bbb")) {
            list.remove("bbb");
        }
        System.out.println(String.join(",", list));
        System.out.println(list.get(0) + list.get(1));

        System.out.println(list.indexOf("ccc"));

        String remove = list.remove(0);
        System.out.println(remove);


    }

    @Test
    public void test12() { // java中的等值比较
        String s1 = new String("2024-09-13_16");
        String s2 = new String("2024-09-13_16");
        System.out.println(s1 == s2);

        String s3 = "2024-09-13_16";
        String s4 = "2024-09-13_16";
        System.out.println(s3 == s4);

    }

    @Test
    public void testTreeSet() {
        TreeSet set = new TreeSet();
        set.add("2024-09-14_14");
        set.add("2024-09-14_13");
        System.out.println(Arrays.toString(set.toArray()));
        System.out.println(String.join(",", set));

    }

    /**
     * 对象内容，被修改会影响原先内容！！
     */
    @Test
    public void test13() {
        HashMap<String, HashMap<String, String>> map1 = new HashMap<>();
        HashMap<String, HashMap<String, String>> map2 = new HashMap<>();
        HashMap<String, String> putMap = new HashMap<>();
        putMap.put("1", "111");
        map1.put("1", putMap);
        Set<Map.Entry<String, HashMap<String, String>>> entries1 = map1.entrySet();
        //
        System.out.println("*************【遍历map1】***************");
        for (Map.Entry<String, HashMap<String, String>> entry : entries1) {
            String resPath = entry.getKey();
            String s = entry.getValue().get("1");
            System.out.println("resPath：" + resPath + "\ns：" + s);
        }
        //
        map2.put("1", map1.get("1"));
        HashMap<String, String> changeMap = map2.get("1");
        changeMap.put("1", "2222");
        Set<Map.Entry<String, HashMap<String, String>>> entries2 = map2.entrySet();
        System.out.println("*************【遍历map2】***************");
        for (Map.Entry<String, HashMap<String, String>> entry : entries2) {
            String resPath = entry.getKey();
            String s = entry.getValue().get("1");
            System.out.println("resPath：" + resPath + "\ns：" + s);
        }
        //
        System.out.println("*************【验证map1的value有没有被修改】***************");
        for (Map.Entry<String, HashMap<String, String>> entry : entries1) {
            String resPath = entry.getKey();
            String s = entry.getValue().get("1");
            System.out.println("resPath：" + resPath + "\ns：" + s);
        }


    }


    @Test
    public void testJDBC() {
        System.out.println("测试 JDBC API....");

        // 查询mysql数据库，获得数据，封装为map数组
        HashMap<String, String> mergeMap = new HashMap<>();

        String url = "jdbc:mysql://10.192.112.12:3306/bigdata_data?rewriteBatchedStatements=true";
        String user = "bigdata";
        String password = "P_Oa95IW1MdxpybRLs";
        Connection conn = null;
        PreparedStatement pstmt = null;
        try {
            conn = JDBCUtil.getConnectionByArgs(url,user,password);
            // 查询，查询cdcPath和flagPath最后一级目录不相同的【可定不能通过切分来映射，只能查表】。【需要映射】
            String querySQL = "select hdfs_datapath,hdfs_flagpath\n" +
                    "from bigdata_data.ods_jobs_list\n" +
                    "where hdfs_datapath in (select distinct hdfs_datapath\n" +
                    "from bigdata_data.ods_jobs_list\n" +
                    "where SUBSTRING_INDEX(hdfs_datapath, '/', -1)<>SUBSTRING_INDEX(hdfs_flagpath, '/', -1));";

            pstmt = (PreparedStatement) conn.prepareStatement(querySQL);
        } catch (SQLException e) {
            e.printStackTrace();
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }
        // 执行sql
        try {
            ResultSet rs = pstmt.executeQuery();
            while (rs.next()) {
                // 把查询结果封装为，已flag为key的map
                String keyFlag = rs.getString("hdfs_flagpath");
                String valueCdc = rs.getString("hdfs_datapath");
//                mergeMap.put(keyFlag.split("/")[keyFlag.split("/").length-1],valueCdc.split("/")[valueCdc.split("/").length-1]);
                mergeMap.put(keyFlag,valueCdc);
            }

        } catch (SQLException e) {
            e.printStackTrace();
        }
        // 关闭
        JDBCUtil.close(pstmt, conn);
        // 打印查询封装后的结果
        System.out.println("查询条数：" + mergeMap.size());
        for (Map.Entry<String, String> entry : mergeMap.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            System.out.println(key + " ------> " + value);
        }

        String starrocks_flag = "hdfs://ztbihdp/starrocks_flag/binlog_to_paimon__ods_lbu_pdw_aps_pro_aps_db_v1";
        System.out.println(starrocks_flag.replace("starrocks_flag", "paimon_flag"));

        HashMap<String, HashMap<String, String>> maps = new HashMap<>();


            HashMap<String, String> map = new HashMap<>();
            map.put("1","111");
            map.put("2","222");
            ArrayList flagList = new ArrayList<String>();
            for (Map.Entry<String, String> entry : mergeMap.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue();
                if(value.equals("binlog_to_paimon__gc_fbu_wms_allmodule_migrated_eu_new")){
                    System.out.println("这个cdcPath被复用了，拿到所有的flag");
                    flagList.add(key);
                    maps.put(key,map);
                }
            }

        for (Map.Entry<String, HashMap<String, String>> entry : maps.entrySet()) {
            String key = entry.getKey();
            HashMap<String, String> value = entry.getValue();
            System.out.println(key + "---->" + value);
        }

        String dbPathStr = "hdfs://ztbihdp/paimon_pro/ods_lbu_pro_aps_db.db/binlog_to_paimon__ods_lbu_pdw_aps_pro_aps_db_v1";
        String s = "hdfs://ztbihdp/paimon_flag/" + dbPathStr.split("/")[dbPathStr.split("/").length-1];
        System.out.println(s);

    }


}

