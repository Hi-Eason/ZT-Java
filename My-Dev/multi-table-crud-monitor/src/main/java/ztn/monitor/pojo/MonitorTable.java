package ztn.monitor.pojo;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.annotations.SerializedName;
import lombok.Data;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * ClassName: Indicators
 * Package: ztn.monitor.pojo
 * Description: 【读取飞书多维表数据，得到的响应体数据，做映射。就是拿到响应数据】
 *
 * @Author zt25764
 * @Create 2025/7/16 下午2:40
 * @Version 1.0
 */
@Data
public class MonitorTable {
    @JsonProperty("监控日期")// 日期：Number
    private Number  monitor_date;
    @JsonProperty("监控所属账务日期") // 文本：json字符串
    private List<HashMap<String,Object>> monitor_accounting_date;
    @JsonProperty("数据质量指标编码") // 文本：json字符串
    private List<HashMap<String,Object>> quality_indicator_code;
    private String record_id; // 字符串
    @JsonProperty("etl时间") // 日期：Number
    private Number __etl_insert_time__;

    // 下面定义了一个有参构造函数，也生命一个默认构造函数，不然反序列化会失败！
    public MonitorTable() {
    }

    public MonitorTable(Number monitorDate, List<HashMap<String, Object>> monitorAccountingDate, List<HashMap<String, Object>> qualityIndicatorCode) {
        this.monitor_date = monitorDate;
        this.monitor_accounting_date = monitorAccountingDate;
        this.quality_indicator_code = qualityIndicatorCode;
    }


    public boolean hasSameKeys(MonitorTable other) {
        if (this == other) {return true;}
        if (other == null) {return false;}

        // 比较monitor_date
        if (!Objects.equals(this.monitor_date, other.monitor_date)) {
            return false;
        }

        // 比较monitor_accounting_date
        if (!compareComplexLists(this.monitor_accounting_date, other.monitor_accounting_date)) {
            return false;
        }

        // 比较quality_indicator_code
        return compareComplexLists(this.quality_indicator_code, other.quality_indicator_code);
    }

    /**
     * 比较两个复杂List<HashMap>是否相同
     * @param list1
     * @param list2
     * @return
     */
    private boolean compareComplexLists(List<HashMap<String, Object>> list1, List<HashMap<String, Object>> list2) {
        if (list1 == list2) {return true;}
        if (list1 == null || list2 == null) {return false;}
        if (list1.size() != list2.size()) {return false;}

        // 转换为JSON字符串比较（确保顺序不影响结果）
        String json1 = toJsonString(list1);
        String json2 = toJsonString(list2);

        return json1.equals(json2);
    }

    /**
     * 将复杂对象转换为JSON字符串（用于比较）
     * @param obj
     * @return
     */
    private String toJsonString(Object obj) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            return mapper.writeValueAsString(obj);
        } catch (Exception e) {
            throw new RuntimeException("Failed to convert object to JSON string", e);
        }
    }
}
