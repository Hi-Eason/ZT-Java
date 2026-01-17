package ztn.monitor.pojo;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
public class Indicators {
    @JsonProperty("指标自动编号") // 映射相应数据中key是中文的情况
    private List<HashMap<String,Object>>  indicator_auto_id;
    // 这个是 object (公式)
    @JsonProperty("指标编码")
    private Object  indicator_code;
//    @JsonProperty("record_id")
    private String  record_id;
    @JsonProperty("指标中文名称") // 文本：返回的是：对象数组
    private List<HashMap<String,Object>>  indicator_chinese_name;
    @JsonProperty("指标标准名称")
    private List<HashMap<String,Object>>  indicator_standard_name;
    @JsonProperty("指标定义")
    private List<HashMap<String,Object>>  indicator_definition;
    @JsonProperty("指标公式")
    private List<HashMap<String,Object>>  indicator_formula;
    @JsonProperty("指标单位")
    private List<HashMap<String,Object>>  indicator_unit;
    @JsonProperty("监控阈值")
    private List<HashMap<String,Object>>  monitoring_threshold;
    @JsonProperty("数据核查范围")
    private List<HashMap<String,Object>>  data_check_range;
    @JsonProperty("指标维度")
    private List<HashMap<String,Object>>  indicator_dimension;
    @JsonProperty("指标频率属性")
    private List<HashMap<String,Object>>  index_frequency_attribute;

    @JsonProperty("重要程度")// 单选：API返回的就是个String
    private String importance_level;
    @JsonProperty("指标状态")
    private String indicator_status;
    @JsonProperty("质量维度")
    private String quality_dimension;
    @JsonProperty("稽查BU")
    private String check_bu;
    @JsonProperty("数据节点")
    private String data_node;
    @JsonProperty("财务节点")
    private String financial_node;
    @JsonProperty("数据分类")
    private String data_category;

    @JsonProperty("业务环节")
    private List<HashMap<String,Object>>  business_link;
    @JsonProperty("数据类型")
    private String  data_type;
    @JsonProperty("指标提出人")
    private List<HashMap<String,Object>>  indicator_proposer;
    @JsonProperty("指标关注人")
    private List<HashMap<String,Object>>  indicator_follower;
    @JsonProperty("指标口径编写人")
    private List<HashMap<String,Object>>  indicator_writer;
    @JsonProperty("质量问题排查人")
    private List<HashMap<String,Object>>  quality_issue_investigator;

    @JsonProperty("指标进度状态")
    private String indicator_progress_status;
    @JsonProperty("开发等级")
    private String development_level;
    @JsonProperty("指标链路分类")
    private String indicator_link_type;

    @JsonProperty("对应需求链接")
    private List<HashMap<String,Object>> demand_link;
//    private String demand_link;
    @JsonProperty("需求编号")
    private List<HashMap<String,Object>>  demand_id;
    @JsonProperty("备注")
    private List<HashMap<String,Object>>  remark;

    // 注意：（单项关联）返回值类型也是object
    @JsonProperty("父记录")
    private Object  parent_record;
    @JsonProperty("开发人员")
    private List<HashMap<String,Object>>  developer;
    @JsonProperty("开发开始时间") // 日期
//    private List<HashMap<String,Object>>  development_start_time;
    private Number development_start_time;
    @JsonProperty("开发结束时间")
    private Number development_end_time;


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
            System.err.println("Indicators 类中没有字段：" + fieldName);
        }
    }
}



