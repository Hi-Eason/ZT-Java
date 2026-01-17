package ztn.monitor.utils;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.lark.oapi.Client;
import com.lark.oapi.core.request.RequestOptions;
import com.lark.oapi.service.bitable.v1.model.*;
import org.apache.http.entity.StringEntity;
import org.apache.log4j.Logger;
import ztn.monitor.pojo.Contant;

import java.util.*;

public class FeishuUtil {

    // 添加日志记录器
    private static final Logger logger = Logger.getLogger(FeishuUtil.class);

    public static String getTenantAccessToken(String appId, String appSecret) {
        Map header = new HashMap<>();
        header.put("Content-Type", "application/json; charset=utf-8");
        Map params = new HashMap<>();
        StringEntity entity = new StringEntity("{\"app_id\":\"" + appId + "\",\"app_secret\":\"" + appSecret + "\"}", "utf-8");
//        System.out.println(entity.toString());
        // 调用工具类 HttpClientUtil的post方法，发送请求
        String resp = HttpClientUtil.post("https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal", header, params, entity);
        // 调用工具类 JsonUtils
        Map restMap = JsonUtils.parseObject(resp, Map.class);
        return (String) restMap.get("tenant_access_token");
    }

    /**
     * 条件查询
     *
     * @param appId
     * @param appSecret
     * @param tableToken
     * @param tableId
     * @param filterbody
     * @param page_token
     * @return
     */
    public static List searchAppTable(String appId, String appSecret, String tableToken, String tableId, JSONArray filterbody, String page_token) {
        List result = new ArrayList();
        Client client = null;
        try {
            client = Client.newBuilder(appId, appSecret).build();
            String access_token = FeishuUtil.getTenantAccessToken(Contant.APP_ID, Contant.APP_SECRET);

            // 构建请求体对象
            SearchAppTableRecordReqBody.Builder reqbody = SearchAppTableRecordReqBody.newBuilder()
                    .automaticFields(true);// 请求体对象的Builder对象，并设置一个属性值
            //
            if (filterbody != null && filterbody.size() > 0) {
                Condition[] conditions = new Condition[filterbody.size()];
                // 条件数组
                for (int i = 0; i < filterbody.size(); i++) {
                    JSONObject obj = filterbody.getJSONObject(i);
                    conditions[i] = Condition.newBuilder()
                            .fieldName(obj.getString("fieldName"))
                            .operator(obj.getString("operator"))
                            .value(obj.getJSONArray("value").toArray(new String[0]))
                            .build();
                }
                reqbody.filter(FilterInfo.newBuilder()
                        .conjunction("and")
                        .conditions(conditions).build());
            }
            // 构建请求对象(包含请求体)
            SearchAppTableRecordReq.Builder builder = SearchAppTableRecordReq.newBuilder()
                    .appToken(tableToken)
                    .tableId(tableId)
                    .pageSize(500)
                    .searchAppTableRecordReqBody(reqbody.build());
            if (page_token != null) {
                builder.pageToken(page_token);
            }
            SearchAppTableRecordReq req = builder.build();

            // 发起请求，获取结果
            SearchAppTableRecordResp resp = client.bitable().appTableRecord().search(req, RequestOptions.newBuilder()
                    .tenantAccessToken(access_token)
                    .build());
            if (!resp.success()) {
                System.out.println(String.format("code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                logger.error(String.format("飞书接口调用失败: code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                return null;
            }
            AppTableRecord[] records = resp.getData().getItems();
            for (AppTableRecord record : records) {
                result.add(record);
            }
            // TODO：递归调用。 has_more：是否还有更多项
            // page_token 分页标记，当 has_more 为 true 时，会同时返回新的 page_token，否则不返回 page_token
            if (resp.getData().getHasMore().booleanValue()) {
                result.addAll(searchAppTable(appId, appSecret, tableToken, tableId, filterbody, resp.getData().getPageToken()));
            }
        } catch (Exception e) {
            logger.error("查询飞书多维表数据异常", e);
            e.printStackTrace();
        } finally {
            if (client != null) {
                try {
                    // 尝试关闭客户端连接以避免线程阻塞
                    client = null;
                } catch (Exception e) {
                    logger.error("关闭飞书客户端连接异常", e);
                }
            }
        }
        return result;
    }

    /**
     * 条件查询 【只查询部分字段】，之后和优化，合并上面的方法为一个。
     *
     * @param appId
     * @param appSecret
     * @param tableToken
     * @param tableId
     * @param filterbody
     * @param page_token
     * @return
     */
    public static List searchAppTablePartField(String appId, String appSecret, String tableToken, String tableId, JSONArray filterbody, String page_token) {
        List result = new ArrayList();
        Client client = null;
        try {
            client = Client.newBuilder(appId, appSecret).build();
            String access_token = FeishuUtil.getTenantAccessToken(Contant.APP_ID, Contant.APP_SECRET);

            // 构建请求体对象
            SearchAppTableRecordReqBody.Builder reqbody = SearchAppTableRecordReqBody.newBuilder()
                    // TODO:合并
                    .fieldNames(new String[] {
                            "监控日期",
                            "监控所属账务日期",
                            "数据质量指标编码",
                            "etl时间"
                    })
                    .automaticFields(true);// 请求体对象的Builder对象，并设置一个属性值
            //
            if (filterbody != null && filterbody.size() > 0) {
                Condition[] conditions = new Condition[filterbody.size()];
                // 条件数组
                for (int i = 0; i < filterbody.size(); i++) {
                    JSONObject obj = filterbody.getJSONObject(i);
                    conditions[i] = Condition.newBuilder()
                            .fieldName(obj.getString("fieldName"))
                            .operator(obj.getString("operator"))
                            .value(obj.getJSONArray("value").toArray(new String[0]))
                            .build();
                }
                reqbody.filter(FilterInfo.newBuilder()
                        .conjunction("and")
                        .conditions(conditions).build());
            }
            // 构建请求对象(包含请求体)
            SearchAppTableRecordReq.Builder builder = SearchAppTableRecordReq.newBuilder()
                    .appToken(tableToken)
                    .tableId(tableId)
                    .pageSize(500)
                    .searchAppTableRecordReqBody(reqbody.build());
            if (page_token != null) {
                builder.pageToken(page_token);
            }
            SearchAppTableRecordReq req = builder.build();

            // 发起请求，获取结果
            SearchAppTableRecordResp resp = client.bitable().appTableRecord().search(req, RequestOptions.newBuilder()
                    .tenantAccessToken(access_token)
                    .build());
            if (!resp.success()) {
                System.out.println(String.format("code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                return null;
            }
            AppTableRecord[] records = resp.getData().getItems();
            for (AppTableRecord record : records) {
                result.add(record);
            }
            // TODO：递归调用。 has_more：是否还有更多项
            // page_token 分页标记，当 has_more 为 true 时，会同时返回新的 page_token，否则不返回 page_token
            if (resp.getData().getHasMore().booleanValue()) {
//                result.addAll(searchAppTable(appId, appSecret, tableToken, tableId, filterbody, resp.getData().getPageToken()));
                result.addAll(searchAppTablePartField(appId, appSecret, tableToken, tableId, filterbody, resp.getData().getPageToken()));
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            if (client != null) {

            }
        }
        return result;
    }


    /**
     * 批量新增
     *
     * @param appId
     * @param appSecret
     * @param tableToken
     * @param tableId
     * @param mapList
     * @return 返回，插入结果集。可以拿到 record_id
     */
    public static List addBatchAppTable(String appId, String appSecret, String tableToken, String tableId, List<HashMap<String, Object>> mapList) {
        List result = new ArrayList();
        Client client = null;
        try {
            client = Client.newBuilder(appId, appSecret).build();
            String access_token = FeishuUtil.getTenantAccessToken(Contant.APP_ID, Contant.APP_SECRET);

            // 分批处理，每批800条记录
            int batchSize = 800;
            for (int i = 0; i < mapList.size(); i += batchSize) {
                int endIndex = Math.min(i + batchSize, mapList.size());
                List<HashMap<String, Object>> subList = mapList.subList(i, endIndex);
                
                // 构建请求【records数据列表】
                AppTableRecord[] appTableRecords = new AppTableRecord[subList.size()];
                for (int j = 0; j < subList.size(); j++) {
                    appTableRecords[j] = AppTableRecord.newBuilder()
                            .fields(subList.get(j)).build();
                }

                BatchCreateAppTableRecordReqBody.Builder reqbody = BatchCreateAppTableRecordReqBody.newBuilder()
                        .records(appTableRecords);

                // 构建请求对象(包含请求路径（token和table_id、请求体)
                BatchCreateAppTableRecordReq.Builder builder = BatchCreateAppTableRecordReq.newBuilder()
                        .appToken(tableToken)
                        .tableId(tableId)
                        .batchCreateAppTableRecordReqBody(reqbody.build());

                BatchCreateAppTableRecordReq req = builder.build();

                // 发起请求，获取结果
                BatchCreateAppTableRecordResp resp = client.bitable().appTableRecord().batchCreate(req, RequestOptions.newBuilder()
                        .tenantAccessToken(access_token)
                        .build());
                if (!resp.success()) {
                    System.out.println(String.format("code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                    logger.error(String.format("飞书批量插入接口调用失败: code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                    return null;
                }

                AppTableRecord[] records = resp.getData().getRecords();

                for (AppTableRecord record : records) {
                    result.add(record);
                }
                
                System.out.println("已插入 " + result.size() + "/" + mapList.size() + " 条记录");
                logger.info("已插入 " + result.size() + "/" + mapList.size() + " 条记录");
            }
        } catch (Exception e) {
            logger.error("批量插入飞书多维表数据异常", e);
            e.printStackTrace();
        } finally {
            if (client != null) {
                try {
                    // 尝试关闭客户端连接以避免线程阻塞
                    client = null;
                } catch (Exception e) {
                    logger.error("关闭飞书客户端连接异常", e);
                }
            }
        }
        return result;
    }

    /**
     * 批量修改：且每次插入不超过1000条（飞书多维表限制）
     *
     * @param appId
     * @param appSecret
     * @param tableToken
     * @param tableId
     * @param maps:key为  record_id，value为 mysql记录
     */
    public static void updateBatchAppTable(String appId, String appSecret, String tableToken, String tableId, HashMap<String, HashMap<String, Object>> maps) {
//        List result = new ArrayList();
        Client client = null;
        try {
            client = Client.newBuilder(appId, appSecret).build();
            String access_token = FeishuUtil.getTenantAccessToken(Contant.APP_ID, Contant.APP_SECRET);

            // 构建请求体
            AppTableRecord[] appTableRecords = new AppTableRecord[maps.size()];
            Iterator<String> iterator = maps.keySet().iterator();
            int size = maps.size();
            int i = 0;
            while (iterator.hasNext()) {
                // i = i++;
                String recordId = iterator.next();
                HashMap<String, Object> data = maps.get(recordId);
                if (i < size) {
                    appTableRecords[i] = AppTableRecord.newBuilder()
                            .fields(data)
                            .recordId(recordId)
                            .build();
                }
                i += 1;
            }

            BatchUpdateAppTableRecordReqBody.Builder reqbody = BatchUpdateAppTableRecordReqBody.newBuilder()
                    .records(appTableRecords);

            // 构建请求对象(包含请求体)
            BatchUpdateAppTableRecordReq.Builder builder = BatchUpdateAppTableRecordReq.newBuilder()
                    .appToken(tableToken)
                    .tableId(tableId)
                    .batchUpdateAppTableRecordReqBody(reqbody.build());

            BatchUpdateAppTableRecordReq req = builder.build();

            // 发起请求，获取结果
            BatchUpdateAppTableRecordResp resp = client.bitable().appTableRecord().batchUpdate(req, RequestOptions.newBuilder()
                    .tenantAccessToken(access_token)
                    .build());
            if (!resp.success()) {
                System.out.println(String.format("code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                logger.error(String.format("飞书批量更新接口调用失败: code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
//                return null;
                return;
            }
//            AppTableRecord[] records = resp.getData().getRecords();
//
//            for (AppTableRecord record : records) {
//                result.add(record.getRecordId());
//            }
        } catch (Exception e) {
            logger.error("批量更新飞书多维表数据异常", e);
            e.printStackTrace();
        } finally {
            if (client != null) {
                try {
                    // 尝试关闭客户端连接以避免线程阻塞
                    client = null;
                } catch (Exception e) {
                    logger.error("关闭飞书客户端连接异常", e);
                }
            }
        }
//        return result;
        return;
    }


    /**
     * 批量删除接口：注意传record_id数组，若传null，则 清空多维表数据 【多维表维护不易，慎用！！！】
     *
     * @param appId
     * @param appSecret
     * @param tableToken
     * @param tableId
     * @param recordIds
     */
    public static void deleteBatchAppTable(String appId, String appSecret, String tableToken, String tableId, String[] recordIds) {

        Client client = null;
        try {
            client = Client.newBuilder(appId, appSecret).build();
            String access_token = FeishuUtil.getTenantAccessToken(Contant.APP_ID, Contant.APP_SECRET);

            // 查询，获取所有record_id
            if (recordIds == null) {

                List resultList = FeishuUtil.searchAppTable(appId, appSecret, tableToken, tableId, null, null);
                int size = resultList.size();
                recordIds = new String[size];

                for (int i = 0; i < size; i++) {
                    AppTableRecord appTableRecord = (AppTableRecord) resultList.get(i);

                    String recordId = appTableRecord.getRecordId();
                    System.out.println("该条记录的record_id：" + recordId);

                    recordIds[i] = recordId;
                }
            }
            System.out.println("待删除的record_id：" + Arrays.toString(recordIds));
            
            // 分批处理，每批400条记录
            int batchSize = 400;
            for (int i = 0; i < recordIds.length; i += batchSize) {
                int endIndex = Math.min(i + batchSize, recordIds.length);
                String[] subRecordIds = Arrays.copyOfRange(recordIds, i, endIndex);
                
                // 构建请求体
                BatchDeleteAppTableRecordReqBody.Builder reqbody = BatchDeleteAppTableRecordReqBody.newBuilder()
                        .records(subRecordIds);

                // 构建请求对象(包含请求体)
                BatchDeleteAppTableRecordReq.Builder builder = BatchDeleteAppTableRecordReq.newBuilder()
                        .appToken(tableToken)
                        .tableId(tableId)
                        .batchDeleteAppTableRecordReqBody(reqbody.build());

                BatchDeleteAppTableRecordReq req = builder.build();

                // 发起请求，获取结果
                BatchDeleteAppTableRecordResp resp = client.bitable().appTableRecord().batchDelete(req, RequestOptions.newBuilder()
                        .tenantAccessToken(access_token)
                        .build());
                if (!resp.success()) {
                    System.out.println(String.format("code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                    logger.error(String.format("飞书批量删除接口调用失败: code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                    System.out.println("批量删除失败....。。");
                    System.exit(-1);
                }
                
                System.out.println("已删除 " + (i + subRecordIds.length) + "/" + recordIds.length + " 条记录");
                logger.info("已删除 " + (i + subRecordIds.length) + "/" + recordIds.length + " 条记录");
            }
        } catch (Exception e) {
            logger.error("批量删除飞书多维表数据异常", e);
            e.printStackTrace();
        } finally {
            if (client != null) {
                try {
                    // 尝试关闭客户端连接以避免线程阻塞
                    client = null;
                } catch (Exception e) {
                    logger.error("关闭飞书客户端连接异常", e);
                }
            }
        }
    }


    public static void main(String[] args) {
        /*long begin = System.currentTimeMillis();
        JSONArray filterbody = new JSONArray();
        JSONObject obj = new JSONObject();
        obj.put("fieldName", "最后更新时间");
        obj.put("operator", "isGreater");
        List<String> values = new ArrayList();
        values.add("ExactDate");
        values.add("1702449755000");
        obj.put("value", values);
        filterbody.add(obj);
        List list = FeishuUtil.searchAppTable("cli_a8f30359cb7a1013", "b3cJ6Hxw0eJkiq0AAmg3OqhFxm8eGEW0", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblVKfOLrxqCzm8R", filterbody, null);
//        System.out.println("查询结果：" + list.toArray().toString());
        for (Object o : list) {
            AppTableRecord record = (AppTableRecord) o;
            Map<String, Object> fieldsMap = record.getFields();
            String recordId = record.getRecordId();
            System.out.println("该条记录的record_id：" + recordId);
            // 遍历map
            Set<String> keySet = fieldsMap.keySet();
            Iterator<String> iterator = keySet.iterator();
            while (iterator.hasNext()){
                String key = iterator.next();
                System.out.println(key + "  --->  "+ fieldsMap.get(key));
            }
            System.out.println("\n*********************************\n");
        }
        long end = System.currentTimeMillis();
        System.out.println("查询总耗时：" + (end - begin) + "");*/
    }

}
