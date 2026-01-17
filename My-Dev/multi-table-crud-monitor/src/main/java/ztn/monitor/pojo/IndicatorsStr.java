package ztn.monitor.pojo;

import lombok.Data;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * ClassName: Indicators
 * Package: ztn.monitor.pojo
 * Description:【响应体数据，比如：文本类型，获得的数据是个List<HashMap<String,Object>>，只截取文本内容，插入数据库】
 *
 * @Author zt25764
 * @Create 2025/7/16 下午2:40
 * @Version 1.0
 */
@Data
public class IndicatorsStr {
    private String indicator_auto_id;
    private String indicator_code;
    private String record_id;
    private String indicator_chinese_name;
    private String indicator_standard_name;
    private String indicator_definition;
    private String indicator_formula;
    private String indicator_unit;
    private String monitoring_threshold;
    private String data_check_range;
    private String indicator_dimension;
    private String index_frequency_attribute;
    private String importance_level;
    private String indicator_status;
    private String quality_dimension;
    private String check_bu;
    private String data_node;
    private String financial_node;
    private String data_category;
    private String business_link;
    private String data_type;
    //指标提出人 【保留List<HashMap<String,Object>>，是为了之后再写入飞书多维表，能还原多维表效果】
    private List<HashMap<String,Object>> indicator_proposer;
    //指标关注人
    private List<HashMap<String,Object>>  indicator_follower;
    private String indicator_writer;
    //质量问题排查人
    private List<HashMap<String,Object>>  quality_issue_investigator;
    private String indicator_progress_status;
    private String development_level;
    private String indicator_link_type;
    //对应需求链接
    private List<HashMap<String,Object>> demand_link;
    private String demand_id;
    private String remark;
    private Object parent_record;
    //开发人员
    private List<HashMap<String,Object>> developer;
    private String development_start_time;
    private String development_end_time;


    // 使用Map来动态存储所有字段值
    private Map<String, Object> fieldValues = new HashMap<>();

    // 动态字段访问方法
    public Object getField(String fieldName) {
        return fieldValues.getOrDefault(fieldName, null);
    }

    public void setField(String fieldName, Object value) {
        fieldValues.put(fieldName, value);

        // 同时设置到具体字段（如果有）
        try {
            java.lang.reflect.Field field = this.getClass().getDeclaredField(fieldName);
            field.setAccessible(true);
            field.set(this, value);
        } catch (Exception e) {
            // 忽略反射错误，可能字段不存在于具体属性中
        }
    }
}
