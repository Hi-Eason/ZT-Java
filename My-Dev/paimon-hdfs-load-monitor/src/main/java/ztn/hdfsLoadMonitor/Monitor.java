package ztn.hdfsLoadMonitor;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.jboss.netty.util.ExternalResourceUtil;
import ztn.hdfsLoadMonitor.utils.HDFSUtil;
import ztn.hdfsLoadMonitor.utils.JDBCUtil;

import java.io.IOException;
import java.sql.*;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.Date;

/**
 * ClassName: Monitor
 * Package: ztn.hdfsLoadMonitor.utils
 * Description:
 *
 * @Author zt25764
 * @Create 2024/8/13 15:10
 * @Version 1.0
 */
public class Monitor {

    public static final String maxTimePartition = "maxTimePartition";
    public static final String hdfsPreFileTime = "hdfsPreFileTime";
    public static final String nextLoadPartition = "nextLoadPartition";
    public static final String maxLoadTime = "maxLoadTime";
    public static final String maxDdlTime = "maxDdlTime";
    public static final String needLoad = "needLoad";

    // TODO：sr进行切need_load的时候，不会切paimon中已经切好的need_load
    public static final String cdcPaimonNeedLoad = "cdcPaimonNeedLoad";

    // maps的key换成了jobname，那么就需要把增量路径放到 value中
    public static final String cdcPathStr = "cdcPathStr";
    // 多库合并后，jobname复用也不再唯一，唯一的始终是paimon_flag的二级目录。
    // TODO：存储结构重构<key,map>：key存（完整的）标记路径；map存储所有表的字段！



    public static void main(String[] args) {
        long start = System.currentTimeMillis();
        System.out.println(new Date() + " T+1增量路径监控程序启动......");

        Configuration ztbihdpConf = new Configuration();
        ztbihdpConf.set("fs.defaultFS", "hdfs://ztbihdp");

        Path cdcPaimon = new Path("hdfs://ztbihdp/cdcpaimon");
        // TODO：切换增量路径到paimon_pro
        Path paimonPro = new Path("hdfs://ztbihdp/paimon_pro");
        Path paimonFlag = new Path("hdfs://ztbihdp/paimon_flag");
        // TODO：新增doris
        Path cdchdfs = new Path("hdfs://ztbihdp/cdchdfs");
        // TODO：新增sr标记路径
        Path starrocksFlag = new Path("hdfs://ztbihdp/starrocks_flag");
        // TODO：新增归档路径
        Path cdcPaimonHis = new Path("hdfs://ztbihdp/cdcpaimon_his");
        Path paimonFlagHis = new Path("hdfs://ztbihdp/paimon_flag_his");


        HashMap<String, HashMap<String, String>> maps = new HashMap<>();
        // TODO：解决，相同cdcpaimon的key会覆盖，最终只保留 starrocks_flag信息的问题。 【跟换key后，也可以用paimonProMaps】
        HashMap<String, HashMap<String, String>> starrocksMaps = new HashMap<>();
        // TODO：新增paimon_pro + 归档
        HashMap<String, HashMap<String, String>> paimonProMaps = new HashMap<>();
        // TODO：cdchdfs也不要存在maps了
        HashMap<String, HashMap<String, String>> cdchdfsMaps = new HashMap<>();
        // TODO：cdcpaimon和paimon_pro共存的兼容性
        HashMap<String, HashMap<String, String>> tmpMaps = new HashMap<>();

        FileSystem fs = null;
        try {
            fs = HDFSUtil.getFileSystem(ztbihdpConf);
        } catch (IOException e) {
            e.printStackTrace();
            System.out.println("获取时间分区列表，失败！");
        }
        String nameservice = fs.getCanonicalServiceName().split(":")[1];


        FileStatus[] cdcPaimonDB = HDFSUtil.getTimePartitionList(fs, cdcPaimon);
        // TODO：cdcpaimon路径切换到paimon_pro
        FileStatus[] paimonProDB = HDFSUtil.getTimePartitionList(fs, paimonPro);
        FileStatus[] paimonFlagDB = HDFSUtil.getTimePartitionList(fs, paimonFlag);
        // TODO：新增doris
        FileStatus[] cdcHdfsDB = HDFSUtil.getTimePartitionList(fs, cdchdfs);
        // TODO：新增sr
        FileStatus[] starrocksFlagDB = HDFSUtil.getTimePartitionList(fs, starrocksFlag);
        // TODO：新增归档
        FileStatus[] cdcPaimonHisDB = HDFSUtil.getTimePartitionList(fs, cdcPaimonHis);
        FileStatus[] paimonFlagHisDB = HDFSUtil.getTimePartitionList(fs, paimonFlagHis);


        // TODO:解决 owms合并后，造成cdcPath和flagPath不能通过切分拼接来映射。
        // 查询mysql数据库，获得数据，封装为map数组
        HashMap<String, String> mergeMap = new HashMap<>();

//        String url = "jdbc:mysql://10.192.112.12:3306/bigdata_data?rewriteBatchedStatements=true";
//        String user = "bigdata";
//        String password = "P_Oa95IW1MdxpybRLs";
        Connection conn = null;
        PreparedStatement pstmt = null;
        try {
//            conn = JDBCUtil.getConnectionByArgs(url,user,password);
            conn = JDBCUtil.getConnection();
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

        // TODO：新增归档，复用for循环
        ArrayList<FileStatus[]> fileStatusList = new ArrayList<>();
        fileStatusList.add(paimonProDB);
        fileStatusList.add(cdcPaimonHisDB);

        // 遍历 /paimon_pro/ 和 /cdcpaimon_his/ 下所有库
        for (int l = 0; l < fileStatusList.size(); l++) {

            for (int i = 0; i < fileStatusList.get(l).length; i++) {
                //todo:只筛选ods_各BU_业务库名.db的库
                // hdfs://ztbihdp/paimon_pro/ods_lbu_fsp_lbu_1.db
                String perDB = fileStatusList.get(l)[i].getPath().toString().split("/")[4];
                if (!fileStatusList.get(l)[i].isDirectory() || !perDB.matches("^ods_.*\\.db$")) {
                    System.out.println("不是贴源层起的任务，不需要记录，跳过...");
                    continue;
                }
                Path cdcPath = fileStatusList.get(l)[i].getPath();
                FileStatus[] jobnameList = HDFSUtil.getTimePartitionList(fs, cdcPath);

                // 遍历每个cdc存储路径
                for (int j = 0; j < jobnameList.length; j++) {
                    // 定义一个HashMap，存储所有时间分区
                    HashMap<String, String> timePartitionMap = new HashMap<>();

                    String maxTime = "";
                    String preFileName = "";

                    HashSet<String> set = new HashSet();

                    FileStatus dbPathStrInfo = jobnameList[j];
                    Path dbPath = dbPathStrInfo.getPath();
                    String dbPathStr = dbPath.toString();
                    String jobname = dbPathStr.split("/")[5];


                    // todo:这是多库合并|cdc复用
                    Collection<String> values = mergeMap.values();

                    // TODO：先写死筛选 binlog_to_paimon_开头的，减少遍历。
                    if (dbPathStrInfo.isDirectory() && jobname.startsWith("binlog_to_paimon_")) {
                        FileStatus[] timePartitions = HDFSUtil.getTimePartitionList(fs, dbPath);

                        HDFSUtil.sortTimePartition(timePartitions, true);
                        // 时间分区个数
                        int timeCounts = timePartitions.length;

                        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd_HH");
                        String nowTime = sdf.format(new Date());

                        // 找到每个库的最大分区
                        for (int k = 0; k < timeCounts; k++) {

                            FileStatus timePartition = timePartitions[k];
                            Path subPath = timePartition.getPath();
                            String name = subPath.getName();
                            String dt = "";

                            try {
                                dt = name.split("dt=")[1];
                            } catch (Exception e) {
                                // 1
                                System.out.println(e.getMessage());
                                //只能是dt=2024-08-12_09命名的文件夹，不然报错
                                System.out.println(">>>>" + subPath.toString() + "\terror");
                                //break;
                                continue;
                            }

                            if (set.size() < 48) {
                                set.add(dt);
                            }
                        }

                        System.out.println("排序前：" + String.join(",", set));
                        List<String> list = new ArrayList<>(set);
                        Collections.sort(list, new Comparator<String>() {
                            @Override
                            public int compare(String o1, String o2) {
                                return o2.compareTo(o1); // 降序排序
                            }
                        });
                        int listSize = list.size();
                        if (listSize == 0) {//特殊处理：没有分区的情况
                            System.out.println(dbPathStr + " 路径下，没有分区，即可能作业已弃用...");
                            continue;
                        } else if (listSize == 1) {
                            System.out.println(dbPathStr + " 路径下，只有一个分区可用，preFileName = maxTime...");
                            maxTime = list.get(0);
                            preFileName = maxTime;
                        } else {
                            maxTime = list.get(0);
                            preFileName = list.get(1);
                        }

                        if (list.contains(nowTime)) {
                            list.remove(nowTime);
                        }
                        System.out.println("过滤，排序后：" + String.join(",", list));

                        timePartitionMap.put(cdcPathStr, dbPathStr);
                        timePartitionMap.put(maxTimePartition, maxTime);
                        timePartitionMap.put(hdfsPreFileTime, preFileName);
                        timePartitionMap.put(cdcPaimonNeedLoad, String.join(",", list));

                        // paimonProMaps.put(dbPathStr, timePartitionMap);
                        // TODO：改成jobname作为key，遍历paimon_flag容易判断：paimonProMaps.keySet().contains(jobname)
//                    paimonProMaps.put(jobname, timePartitionMap);
                        if (values.contains(dbPathStr)){
                            for (Map.Entry<String, String> entry : mergeMap.entrySet()) {
                                String key = entry.getKey();
                                String value = entry.getValue();
                                if(value.equals(dbPathStr)){
                                    System.out.println(dbPathStr + "：这个cdcPath被复用了，换flag作为key");
                                    // 复制timePartitionMap的内容，而不是引用|地址，给每个flag,这样之后paimon_flag遍历后加T+1信息字段，都只是修改同一个map地址
                                    HashMap<String, String> tmpPerFlagMap = new HashMap<>();
                                    tmpPerFlagMap.putAll(timePartitionMap);
                                    paimonProMaps.put(key,tmpPerFlagMap);
                                }
                                continue;
                            }
                        }else{
                            String flagPath = "";
                            if (l == 0){//paimonProDB
                                flagPath = "hdfs://ztbihdp/paimon_flag/" + dbPathStr.split("/")[dbPathStr.split("/").length-1];
                            }else flagPath = "hdfs://ztbihdp/paimon_flag_his/" + dbPathStr.split("/")[dbPathStr.split("/").length-1];

                            paimonProMaps.put(flagPath, timePartitionMap);
                        }
                    }
                }

            }
        }

        //遍历 每个 cdcpaimon 下的存储路径
        for (int i = 0; i < cdcPaimonDB.length; i++) {
            // 定义一个HashMap，存储所有时间分区
            HashMap<String, String> timePartitionMap = new HashMap<>();

            String maxTime = "";
            String preFileName = "";

            HashSet<String> set = new HashSet();

            FileStatus dbPathStrInfo = cdcPaimonDB[i];
            Path dbPath = dbPathStrInfo.getPath();
            String dbPathStr = dbPath.toString();

            String jobname = dbPath.getName().toString();

            // todo:这是多库合并|cdc复用
            Collection<String> values = mergeMap.values();

            if (dbPathStrInfo.isDirectory()) {
                FileStatus[] timePartitions = HDFSUtil.getTimePartitionList(fs, dbPath);

                HDFSUtil.sortTimePartition(timePartitions, true);
                // 分区个数
                int timeCounts = timePartitions.length;

                SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd_HH");
                String nowTime = sdf.format(new Date());

                // 找到每个库的最大分区
                for (int j = 0; j < timeCounts; j++) {

                    FileStatus timePartition = timePartitions[j];
                    Path subPath = timePartition.getPath();
                    String name = subPath.getName();
                    String dt = "";

                    try {
                        dt = name.split("dt=")[1];
                    } catch (Exception e) {
                        // 1
                        System.out.println(e.getMessage());
                        //只能是dt=2024-08-12_09命名的文件夹，不然报错
                        System.out.println(">>>>" + subPath.toString() + "\terror");
                        //break;
                        continue;
                    }

                    if (set.size() < 48) {
                        set.add(dt);
                    }
                }

                System.out.println("排序前：" + String.join(",", set));
                List<String> list = new ArrayList<>(set);
                Collections.sort(list, new Comparator<String>() {
                    @Override
                    public int compare(String o1, String o2) {
                        return o2.compareTo(o1); // 降序排序
                    }
                });
                int listSize = list.size();
                if (listSize == 0) {//特殊处理：没有分区的情况
                    System.out.println(dbPathStr + " 路径下，没有分区，即可能作业已弃用...");
                    continue;
                } else if (listSize == 1) {
                    System.out.println(dbPathStr + " 路径下，只有一个分区可用，preFileName = maxTime...");
                    maxTime = list.get(0);
                    preFileName = maxTime;
                } else {
                    maxTime = list.get(0);
                    preFileName = list.get(1);
                }

                if (list.contains(nowTime)) {
                    list.remove(nowTime);
                }
                System.out.println("过滤，排序后：" + String.join(",", list));

                timePartitionMap.put(cdcPathStr, dbPathStr);
                timePartitionMap.put(maxTimePartition, maxTime);
                timePartitionMap.put(hdfsPreFileTime, preFileName);
                timePartitionMap.put(cdcPaimonNeedLoad, String.join(",", list));

                // maps.put(dbPathStr, timePartitionMap);
//                maps.put(jobname, timePartitionMap);
                if (values.contains(dbPathStr)){
                    for (Map.Entry<String, String> entry : mergeMap.entrySet()) {
                        String key = entry.getKey();
                        String value = entry.getValue();
                        if(value.equals(dbPathStr)){
                            System.out.println(dbPathStr + "：这个cdcPath被复用了，换flag作为key");
                            // 复制timePartitionMap的内容，而不是引用|地址，给每个flag,这样之后paimon_flag遍历后加T+1信息字段，都只是修改同一个map地址
                            HashMap<String, String> tmpPerFlagMap = new HashMap<>();
                            tmpPerFlagMap.putAll(timePartitionMap);
                            paimonProMaps.put(key,tmpPerFlagMap);
                        }
                        continue;
                    }
                }else{
                    String flagPath = "hdfs://ztbihdp/paimon_flag/" + dbPathStr.split("/")[dbPathStr.split("/").length-1];
                    maps.put(flagPath, timePartitionMap);
                }
            }
        }

        System.out.println("paimonProMaps元素个数：" + paimonProMaps.size());
        System.out.println("maps元素个数：" + maps.size());


        // TODO：新增归档，复用for循环
        ArrayList<FileStatus[]> flagPathList = new ArrayList<>();
        flagPathList.add(paimonFlagDB);
        flagPathList.add(paimonFlagHisDB);
        for (int l = 0; l < flagPathList.size(); l++) {

            //遍历 /paimon_flag/ 和 /paimon_flag_his/ 下所有库
            for (int i = 0; i < flagPathList.get(l).length; i++) {

                String nextLoadTimePartition = "";
                String loadTime = "";
                String ddlTime = "";

                String tmpPreFileTime = "";

                String minTime = ""; //"2024-08-12_09"

                FileStatus dbPathStrInfo = flagPathList.get(l)[i];
                Path dbPath = dbPathStrInfo.getPath();
                String dbPathStr = dbPath.toString();

                String jobname = dbPath.getName().toString();


                // TODO：若paimon_pro和cdcpaimon共存，优先使用paimon_pro的cdc信息 【所以不存在一个maps里，就是方式flagPath相同覆盖】
                if (paimonProMaps.keySet().contains(dbPathStr)) {
                    System.out.println("paimon_pro中有，paimon_flag信息，要在paimon_pro中取...");
                    tmpMaps = paimonProMaps;
                } else if (maps.keySet().contains(dbPathStr)) {
                    System.out.println("还在用cdcpaimon这个路径，还没切换到paimon_pro...");
                    tmpMaps = maps;
                } else {
                    System.out.println(jobname + "：在cdcpaimon和paimon_pro路径下没有标记...");
                    continue;
                }


                String[] cdcpaimonNeedLoads = tmpMaps.get(dbPathStr).get(cdcPaimonNeedLoad).split(",");
                List<String> list = Arrays.asList(cdcpaimonNeedLoads);
                List<String> listResult = new ArrayList<>();


                if (dbPathStrInfo.isDirectory()) {
                    FileStatus[] timePartitions = HDFSUtil.getTimePartitionList(fs, dbPath);
                    // 分区个数
                    int timeCounts = timePartitions.length;
                    // 记录最小分区名,用来赋值给下一个load的值。健壮性：用于只有一个分区的特殊情况
                    for (int j = 0; j < timeCounts; j++) {
                        FileStatus timePartition = timePartitions[j];
                        Path subPath = timePartition.getPath();
                        String name = subPath.getName();
                        String dt = "";

                        try {
                            dt = name.split("dt=")[1];
                        } catch (Exception e) {
                            // 1
                            System.out.println(e.getMessage());
                            //只能是dt=2024-08-12_09命名的文件夹，不然报错
                            System.out.println(">>>>" + subPath.toString() + "\terror");
//                        break;
                            continue;
                        }
                        minTime = dt;
                        System.out.println("paimon_flag增量路径：" + dbPath.toString()
                                + " 最小分区：" + minTime);
                        break;
                    }
                    // 倒序
                    HDFSUtil.sortTimePartition(timePartitions, true);

                    // 遍历每个库中的各个分区，找paimon的标签
                    for (int j = 0; j < timeCounts; j++) {
                        FileStatus timePartition = timePartitions[j];
                        Path subPath = timePartition.getPath();
                        String name = subPath.getName();
                        String dt = "";

                        try {
                            // dt变量为当前的分区：2024-08-12_09
                            dt = name.split("dt=")[1];
                        } catch (Exception e) {
                            // 1
                            System.out.println(e.getMessage());
                            //只能是dt=2024-08-12_09命名的文件夹，不然报错
                            System.out.println(">>>>" + subPath.toString() + "\terror");
//                        break;
                            continue;
                        }

                        try {
                            // TODO:兼容归档标签，不然深度遍历，会很慢！
                            if (loadTime == "" && (fs.exists(new Path(subPath.toString() + "/_data_with_load")) || fs.exists(new Path(subPath.toString() + "/_data_with_load_his")))) {
                                loadTime = dt;
                                // 下一个load的时间分区
                                nextLoadTimePartition = tmpPreFileTime;
                            }
                            if (ddlTime == "" && fs.exists(new Path(subPath.toString() + "/_ddl")) || fs.exists(new Path(subPath.toString() + "/_ddl_his"))) {
                                ddlTime = dt;
                            }
                        } catch (IOException e) {
                            e.printStackTrace();
                        }
                        // 因为倒序，每遍历一个分区，就赋值给tmpPreFileTime。用来回溯得到下一个load的时间分区
                        tmpPreFileTime = dt;

                        //直到找到一个load完的最大分区，才会跳出循环。
                        if (loadTime != "" && ddlTime != "") {
                            break;
                        }
                    }

                    //特殊,没有_data_with_load的的时候，数据库中 下一个load分区值，赋值为最小分区
                    if (loadTime == "") {
                        nextLoadTimePartition = minTime;
                    }

                    if (loadTime != "" && list.contains(loadTime)) {
                        System.out.println("开始根据 max_load 来截断，cdcpaimon || paimon_pro中的need_load...");
                        int maxLoadIndex = list.indexOf(loadTime);

                        for (int j = 0; j < maxLoadIndex; j++) {
                            listResult.add(list.get(j));
                        }
                        System.out.println("最终，paimon库还需load的所有分区：" + String.join(",", listResult));
                    } else if (loadTime.compareTo(list.get(0)) > 0) {
                        System.out.println("max_load大于cdcpaimon || paimon_pro中最大文件。可能是数据缓慢变化，分区过期了被删除了...");
                        System.out.println("清空 list,need_load应为空...");
                    } else {
                        System.out.println("没有任何分区被load，或者延迟太高...");
                        listResult = list;
                    }

                    // 注意：取cdcpaimon的key，而不是paimon_flag的path,若没有这个key,会报错！
                    HashMap<String, String> timePartitionMap = tmpMaps.get(dbPathStr);
                    timePartitionMap.put(nextLoadPartition, nextLoadTimePartition);
                    timePartitionMap.put(maxLoadTime, loadTime);
                    timePartitionMap.put(maxDdlTime, ddlTime);
                    timePartitionMap.put(needLoad, String.join(",", listResult));

                    System.out.println(i + "==> cdcPath：" + timePartitionMap.get(cdcPathStr) + "\n"
                            + " flagPath：" + dbPathStr + "\n"
                            + " max_file：" + timePartitionMap.get(maxTimePartition)
                            + " max_pre_file：" + timePartitionMap.get(hdfsPreFileTime)
                            + " next_load：" + timePartitionMap.get(nextLoadPartition)
                            + " max_load：" + timePartitionMap.get(maxLoadTime)
                            + " max_ddl：" + timePartitionMap.get(maxDdlTime) + "\n"
                            + " paimon_need_load：" + timePartitionMap.get(needLoad) + "\n"
                    );

                }

            }
        }

        //遍历 starrocks_flag 下所有库 【复用paimon_pro和cdcpaimon的binlog】
        for (int i = 0; i < starrocksFlagDB.length; i++) {

            String nextLoadTimePartition = "";
            String loadTime = "";
            String ddlTime = "";

            String tmpPreFileTime = "";

            String minTime = ""; //"2024-08-12_09"


            FileStatus dbPathStrInfo = starrocksFlagDB[i];
            Path dbPath = dbPathStrInfo.getPath();
            // todo:多库合并，转换为paimon_pro和cdcpaimon的flagPath
            String dbPathStr = dbPath.toString().replace("starrocks_flag","paimon_flag");
            String jobname = dbPath.getName().toString();

            // TODO：paimon_pro和cdcpaimon共存，优先使用paimon_pro
            if (paimonProMaps.keySet().contains(dbPathStr)) {
                System.out.println("paimon_pro中有，starrocks_flag信息，要在paimon_pro中取...");
                tmpMaps = paimonProMaps;
            } else if (maps.keySet().contains(dbPathStr)) {
                System.out.println("还在用cdcpaimon这个路径，还没切换到paimon_pro...");
                tmpMaps = maps;
            } else {
                System.out.println(jobname + "：在cdcpaimon和paimon_pro路径下没有标记...");
                continue;
            }

            // TODO:新增starrocks
            System.out.println(jobname + "：sr这个库，复用了paimon的cdcpaimon中的binlog...");
            System.out.println("复制cdcpaimon中的maps的记录...，转存存储到starrocksMaps中，来防止覆盖...");
            starrocksMaps.put(dbPath.toString(), tmpMaps.get(dbPathStr));


            String[] cdcStarrocksNeedLoads = tmpMaps.get(dbPathStr).get(cdcPaimonNeedLoad).split(",");
            List<String> list = Arrays.asList(cdcStarrocksNeedLoads);

            List<String> listResult = new ArrayList<>();

            if (dbPathStrInfo.isDirectory()) {
                FileStatus[] timePartitions = HDFSUtil.getTimePartitionList(fs, dbPath);
                // 分区个数
                int timeCounts = timePartitions.length;
                // 记录最小分区名,用来赋值给下一个load的值。健壮性：用于只有一个分区的特殊情况
                for (int j = 0; j < timeCounts; j++) {
                    FileStatus timePartition = timePartitions[j];
                    Path subPath = timePartition.getPath();
                    String name = subPath.getName();
                    String dt = "";

                    try {
                        dt = name.split("dt=")[1];
                    } catch (Exception e) {
                        // 1
                        System.out.println(e.getMessage());
                        //只能是dt=2024-08-12_09命名的文件夹，不然报错
                        System.out.println(">>>>" + subPath.toString() + "\terror");
//                        break;
                        continue;
                    }
                    minTime = dt;
                    System.out.println("starrocks_flag增量路径：" + dbPath.toString()
                            + " 最小分区：" + minTime);
                    break;
                }
                // 倒序
                HDFSUtil.sortTimePartition(timePartitions, true);

                // 遍历每个库中的各个分区，找starrocks的标签
                for (int j = 0; j < timeCounts; j++) {
                    FileStatus timePartition = timePartitions[j];
                    Path subPath = timePartition.getPath();
                    String name = subPath.getName();
                    String dt = "";

                    try {
                        // dt变量为当前的分区：2024-08-12_09
                        dt = name.split("dt=")[1];
                    } catch (Exception e) {
                        // 1
                        System.out.println(e.getMessage());
                        //只能是dt=2024-08-12_09命名的文件夹，不然报错
                        System.out.println(">>>>" + subPath.toString() + "\terror");
//                        break;
                        continue;
                    }

                    try {
                        if (loadTime == "" && (fs.exists(new Path(subPath.toString() + "/_data_with_load_lsr")))) {
                            loadTime = dt;
                            // 下一个load的时间分区
                            nextLoadTimePartition = tmpPreFileTime;
                        }
                        if (ddlTime == "" && fs.exists(new Path(subPath.toString() + "/_sr_ddl"))) {
                            ddlTime = dt;
                        }
                    } catch (IOException e) {
                        e.printStackTrace();
                    }
                    // 因为倒序，每遍历一个分区，就赋值给tmpPreFileTime。用来回溯得到下一个load的时间分区
                    tmpPreFileTime = dt;

                    //直到找到一个load完的最大分区，才会跳出循环。
                    if (loadTime != "" && ddlTime != "") {
                        break;
                    }
                }

                //特殊,没有_data_with_load_lsr的的时候，数据库中 下一个load分区值，赋值为最小分区
                if (loadTime == "") {
                    nextLoadTimePartition = minTime;
                }

                if (loadTime != "" && list.contains(loadTime)) {
                    System.out.println("开始根据 max_load 来截断，cdcpaimon || paimon_pro中的need_load...");
                    int maxLoadIndex = list.indexOf(loadTime);

                    for (int j = 0; j < maxLoadIndex; j++) {
                        listResult.add(list.get(j));
                    }
                    System.out.println("最终，starrocks库还需load的所有分区：" + String.join(",", listResult));
                } else if (loadTime.compareTo(list.get(0)) > 0) {
                    System.out.println("max_load大于cdcpaimon || paimon_pro中最大文件，可能是数据缓慢变化，分区过期了被删除了...");
                    System.out.println("清空list,need_load应为空...");
                } else {
                    System.out.println("没有任何分区被load，或者延迟太高...");
                    listResult = list;
                }

                // 注意：取cdcpaimon的key，而不是starrocks_flag的path,若没有这个key,会报错！
                HashMap<String, String> paimonTimePartitionMap = starrocksMaps.get(dbPath.toString());
                // TODO：不能直接改paimon的map【注意！！】
                HashMap<String, String> timePartitionMap = new HashMap<>();
                timePartitionMap.putAll(paimonTimePartitionMap);

                timePartitionMap.put(nextLoadPartition, nextLoadTimePartition);
                timePartitionMap.put(maxLoadTime, loadTime);
                timePartitionMap.put(maxDdlTime, ddlTime);
                timePartitionMap.put(needLoad, String.join(",", listResult));

                System.out.println(i + "==> cdcPath：" + timePartitionMap.get(cdcPathStr) + "\n"
                        + " flagPath：" + dbPath.toString() + "\n"
                        + " max_file：" + timePartitionMap.get(maxTimePartition)
                        + " max_pre_file：" + timePartitionMap.get(hdfsPreFileTime)
                        + " next_load：" + timePartitionMap.get(nextLoadPartition)
                        + " max_load：" + timePartitionMap.get(maxLoadTime)
                        + " max_ddl：" + timePartitionMap.get(maxDdlTime) + "\n"
                        + " lsr_need_load：" + timePartitionMap.get(needLoad) + "\n"
                );

                starrocksMaps.put(dbPath.toString(), timePartitionMap);

            }

        }

        //遍历 cdchdfs 下所有库 【多库合并，不影响doris，jar包不同，doris应该还不支持】
        for (int i = 0; i < cdcHdfsDB.length; i++) {
            // 定义一个HashMap，存储所有时间分区
            HashMap<String, String> timePartitionMap = new HashMap<>();

            String maxTime = "";
            String preFileName = "";
            String nextLoadTimePartition = "";
            String loadTime = "";
            String ddlTime = "";
            String minTime = "";
            String needLoadTmp = "";

            String tmpPreFileTime = "";
            ArrayList<String> list = new ArrayList();

            FileStatus dbPathStrInfo = cdcHdfsDB[i];
            Path dbPath = dbPathStrInfo.getPath();
            String dbPathStr = dbPath.toString();

            String jobname = dbPath.getName().toString();

            if (dbPathStrInfo.isDirectory()) {
                FileStatus[] timePartitions = HDFSUtil.getTimePartitionList(fs, dbPath);
                // 分区个数
                int timeCounts = timePartitions.length;
                // 记录最小分区名,用来赋值给下一个load的值。健壮性：用于只有一个分区的特殊情况
                for (int j = 0; j < timeCounts; j++) {
                    FileStatus timePartition = timePartitions[j];
                    Path subPath = timePartition.getPath();
                    String name = subPath.getName();
                    String dt = "";

                    try {
                        dt = name.split("dt=")[1];
                    } catch (Exception e) {
                        // 1
                        System.out.println(e.getMessage());
                        //只能是dt=2024-08-12_09命名的文件夹，不然报错
                        System.out.println(">>>>" + subPath.toString() + "\terror");
//                        break;
                        continue;
                    }
                    minTime = dt;
                    System.out.println("cdchdfs增量路径：" + dbPath.toString()
                            + " 最小分区：" + minTime);
                    break;
                }
                // 倒序
                HDFSUtil.sortTimePartition(timePartitions, true);

                SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd_HH");
                String nowTime = sdf.format(new Date());

                // 遍历每个库中的各个分区，找doris的标签
                for (int j = 0; j < timeCounts; j++) {
                    FileStatus timePartition = timePartitions[j];
                    Path timePartitionPath = timePartition.getPath();
                    String name = timePartitionPath.getName();
                    String dt = "";

                    try {
                        dt = name.split("dt=")[1];
                    } catch (Exception e) {
                        // 1
                        System.out.println(e.getMessage());
                        System.out.println(">>>>" + timePartitionPath.toString() + "\terror");
                        break;
//                        continue;
                    }
                    if (j == 0) {
                        maxTime = dt;
                    }
                    // 延迟变化的时候，最大分区就已经_load，就会break跳出循环，执行不到j=1，preFileName=""
                    if (j == 1) {
                        preFileName = dt;
                    }

                    try {
                        if (loadTime == "" && fs.exists(new Path(timePartitionPath.toString() + "/_load"))) {
                            loadTime = dt;
                            // 下一个load的时间分区
                            nextLoadTimePartition = tmpPreFileTime;
                        }
                        if (ddlTime == "" && fs.exists(new Path(timePartitionPath.toString() + "/_ddl"))) {
                            ddlTime = dt;
                        }
                    } catch (IOException e) {
                        e.printStackTrace();
                    }

                    // 因为倒序，每遍历一个分区，就赋值给tmpPreFileTime。用来回溯得到下一个load的时间分区
                    tmpPreFileTime = dt;

                    // TODO:优化：将除了当前自然时间对应的分区外，所有还没有load的分区，加入needLoadTmp中;
                    //  对于废弃的，没有load会很多，需要过滤，不然插入报错！【2天，就不写了】
                    if (loadTime == "" && !nowTime.equals(dt) && list.size() < 48) {
                        list.add(dt);
                    }

                    //直到找到一个load完的最大分区，才会跳出循环。【需要加上判断条件preFileName !=""】
                    if (loadTime != "" && ddlTime != "" && preFileName != "") {
                        break;
                    }
                }

                needLoadTmp = String.join(",", list);

                // 没有时间分区
                if (maxTime == "" && preFileName == "") {
                    System.out.println(dbPathStr + " 路径下，没有分区，即可能作业已弃用...");
                    // 不记录在maps里 【可以记录，数据库里面就死空字符串，而不是null】
                    continue;
                }
                //特殊，只有一个时间分区的时候，最大分区前一个分区，和最大分区名相同
                if (timeCounts == 1) {
                    preFileName = maxTime;
                }
                //特殊,没有_load的的时候，数据库中 下一个load分区值，赋值为最小分区
                if (loadTime == "") {
                    nextLoadTimePartition = minTime;
                }

                timePartitionMap.put(cdcPathStr, dbPathStr);
                timePartitionMap.put(maxTimePartition, maxTime);
                timePartitionMap.put(hdfsPreFileTime, preFileName);
                timePartitionMap.put(nextLoadPartition, nextLoadTimePartition);
                timePartitionMap.put(maxLoadTime, loadTime);
                timePartitionMap.put(maxDdlTime, ddlTime);
                timePartitionMap.put(needLoad, needLoadTmp);

                System.out.println(i + "==> cdcPath：" + timePartitionMap.get(cdcPathStr) + "\n"
                        + " flagPath：" + dbPath.toString() + "\n"
                        + " max_file：" + timePartitionMap.get(maxTimePartition)
                        + " max_pre_file：" + timePartitionMap.get(hdfsPreFileTime)
                        + " next_load：" + timePartitionMap.get(nextLoadPartition)
                        + " max_load：" + timePartitionMap.get(maxLoadTime)
                        + " max_ddl：" + timePartitionMap.get(maxDdlTime) + "\n"
                        + " doris_need_load：" + timePartitionMap.get(needLoad) + "\n"
                );
//                nextLoadTimePartition ="".equals(nextLoadTimePartition)? loadTime: nextLoadTimePartition;

//                maps.put(jobname, timePartitionMap);
//                cdchdfsMaps.put(jobname, timePartitionMap);
                cdchdfsMaps.put(dbPathStr, timePartitionMap);
            }

        }
        System.out.println("cdchdfsMaps元素个数：" + cdchdfsMaps.size());
        // 关闭 FileSystem 对象
        try {
            if (fs != null) {
                fs.close();
            }
        } catch (IOException e) {
            e.printStackTrace();
        }


        Set<Map.Entry<String, HashMap<String, String>>> entries = maps.entrySet();
        // TODO:新增starrocks
        Set<Map.Entry<String, HashMap<String, String>>> starrocksEntries = starrocksMaps.entrySet();
        // TODO:切换paimon_pro
        Set<Map.Entry<String, HashMap<String, String>>> paimonProEntries = paimonProMaps.entrySet();
        // TODO:cdchdfs
        Set<Map.Entry<String, HashMap<String, String>>> cdchdfsEntries = cdchdfsMaps.entrySet();

        ArrayList<Set<Map.Entry<String, HashMap<String, String>>>> entryList = new ArrayList<>();
        entryList.add(entries);
        entryList.add(starrocksEntries);
        entryList.add(paimonProEntries);
        entryList.add(cdchdfsEntries);


        int dbCount = 0;
        Connection conn2 = null;
        PreparedStatement statm = null;
        try {
            conn2 = JDBCUtil.getConnection();
            conn2.setAutoCommit(false);
            String sql = "insert into bigdata_data.ods_t1_job_status_detail (jobname,hdfs_datapath,hdfs_flagpath,data_last_datetimehour,data_last_pre_datetimehour,ddl_last_datetimehour,writetoods_last_datetimehour,need_load)"
                    + "values(?,?,?,?,?,?,?,?)"
                    + "on duplicate key update hdfs_datapath = values(hdfs_datapath),hdfs_flagpath = values(hdfs_flagpath),data_last_datetimehour = values(data_last_datetimehour),data_last_pre_datetimehour = values(data_last_pre_datetimehour),ddl_last_datetimehour = values(ddl_last_datetimehour),writetoods_last_datetimehour = values(writetoods_last_datetimehour),need_load = values(need_load),update_time = values(update_time)";
            statm = (PreparedStatement) conn2.prepareStatement(sql);
        } catch (SQLException e) {
            e.printStackTrace();
        } catch (ClassNotFoundException e) {
            e.printStackTrace();
        }

        //遍历所有待插入的数据...
        for (int i = 0; i < entryList.size(); i++) {
            for (Map.Entry<String, HashMap<String, String>> tmpEntry : entryList.get(i)) {
                //tmpEntry：每个库的key，value组成的Entry。
                dbCount += 1;
                //resPath：各个库名
                String resPath = tmpEntry.getKey();
                HashMap<String, String> value = tmpEntry.getValue();
                // TODO：切换paimon_pro
                String cdcPath = value.get(cdcPathStr);
                String[] strs = cdcPath.split("/");
                String jobname = cdcPath.split("/")[strs.length-1];


                String resFileTime = value.get(maxTimePartition);
                String resPreTime = value.get(hdfsPreFileTime);
                String resNextTime = value.get(nextLoadPartition);
                String resLoadTime = value.get(maxLoadTime);
                String resDdlTime = value.get(maxDdlTime);
                String resNeedLoad = value.get(needLoad);

                try {
                    statm.setString(1, jobname);
                    statm.setString(2, cdcPath);
//                    if(i==0){//maps都是存储的paimon_flag下的标记信息
//                        statm.setString(3,cdcPath.replace("cdcpaimon","paimon_flag"));
//                    }else if (i==1){//增量路径可能是paimon_pro，也可能是cdcpaimon；但标记路径都是starrocks_flag
//                        String flagPath = "hdfs://ztbihdp/starrocks_flag/" + jobname;
//                        statm.setString(3,flagPath);
//                    } else if (i==2) {//paimonProMaps同maps都是存储的paimon_flag下的标记信息
//                        String flagPath = "hdfs://ztbihdp/paimon_flag/" + jobname;
//                        statm.setString(3,flagPath);
//                    }else {//cdchdfsMaps都是存储的Doris的标记信息，增量路径和标记路径是同一个路径。
//                        statm.setString(3,cdcPath);
//                    }
                    statm.setString(3,resPath);

                    statm.setString(4, resFileTime);
                    statm.setString(5, resPreTime);
                    statm.setString(6, resDdlTime);
                    statm.setString(7, resLoadTime);
                    statm.setString(8, resNeedLoad);

                    // 将所有insert，添加到批处理队列中。
                    statm.addBatch();
                    // TODO:每200条执行一次
                    if (dbCount % 200 == 0) {
                        statm.executeBatch();
                        conn2.commit();
                    }
                } catch (SQLException e) {
                    e.printStackTrace();
                }

            }
        }

        if (dbCount % 200 != 0) {
            try {
                System.out.println("插入数据库");
                statm.executeBatch();
                conn2.commit();
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }
        // 关闭
        JDBCUtil.close(statm, conn2);

        long end = System.currentTimeMillis();
        System.out.println("程序运行总耗时：" + (end - start));
    }
}
