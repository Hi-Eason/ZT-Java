package ztn.hdfsLoadMonitor.utils;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.util.Arrays;

/**
 * ClassName: HDFSUtil
 * Package: ztn.hdfsLoadMonitor.utils
 * Description:
 *
 * @Author zt25764
 * @Create 2024/8/13 13:37
 * @Version 1.0
 */
public class HDFSUtil {
    public static FileSystem getFileSystem(Configuration conf) throws IOException {
        FileSystem fs = FileSystem.newInstance(conf);
        return fs;
    }

    public static FileStatus[] getTimePartitionList(FileSystem fs, Path path){

        FileStatus[] files = new FileStatus[0];
        try {
            files = fs.listStatus(path);
        } catch (IOException e) {
            e.printStackTrace();
            System.out.println("获取文件系统异常,退出");
            System.exit(-1);
        }
        return files;

    }


    /**
     * 时间分区排序，reverseflag = true，表示要反转，即降序。
     * @param files
     * @param reverseflag true:asc fase:desc
     */
    public static void sortTimePartition(FileStatus[] files, Boolean reverseflag){
        int reverse = 1;
        if (reverseflag) {
            reverse = -1;
        }
        Arrays.sort(files,new TimePartitionCompator(reverse));
    }

    /**
     * 获取最大修改文件时间
     * @param files
     * @return
     */
    public static Long getMaxModifyTime(FileStatus[] files) {
        Long maxModifyTime = 0L;
        for (int i = 0; i < files.length; i++ ){
            FileStatus file = files[i];
            maxModifyTime = file.getModificationTime() > maxModifyTime ? file.getModificationTime() : maxModifyTime;
        }
        return maxModifyTime;
    }


}
