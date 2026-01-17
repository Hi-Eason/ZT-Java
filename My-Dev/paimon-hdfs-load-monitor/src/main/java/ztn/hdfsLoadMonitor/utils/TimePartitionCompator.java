package ztn.hdfsLoadMonitor.utils;

import org.apache.hadoop.fs.FileStatus;

import java.util.Comparator;

/**
 * ClassName: TimePartitionCompator
 * Package: ztn.hdfsLoadMonitor.utils
 * Description:
 *
 * @Author zt25764
 * @Create 2024/8/13 14:09
 * @Version 1.0
 */
public class TimePartitionCompator implements Comparator<FileStatus> {
    public int reverse;
    FileStatus fs = new FileStatus();

    public TimePartitionCompator(int reverse) {
        this.reverse = reverse;
    }

    @Override
    public int compare(FileStatus o1, FileStatus o2) {
        String s1 = o1.getPath().getName();
        String s2 = o2.getPath().getName();
        if ((s1.compareTo(s2) < 0)) {
            return -1 * this.reverse;
        } else if ((s1.compareTo(s2) > 0)) {
            return 1 * this.reverse;
        }else return 0;
    }
}
