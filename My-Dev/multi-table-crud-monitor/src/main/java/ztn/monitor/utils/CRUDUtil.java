package ztn.monitor.utils;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.http.entity.StringEntity;

import java.util.*;

import com.lark.oapi.Client;
import com.lark.oapi.core.utils.Jsons;
import com.lark.oapi.service.bitable.v1.model.*;
import java.util.HashMap;
import com.lark.oapi.core.request.RequestOptions;


/**
 * ClassName: CRUDUtil
 * Description:  lhx给的demo
 *
 * @Author 孙威
 * @Create 2024/8/25 19:18
 * @Version 1.0
 */
public class CRUDUtil {
    public static String getAccessToken(String appId, String appSecret) {
        Map header = new HashMap<>();
        header.put("Content-Type", "application/json; charset=utf-8");
        Map params = new HashMap<>();
        StringEntity entity = new StringEntity("{\"app_id\":\""+appId+"\",\"app_secret\":\""+appSecret+"\"}", "utf-8");
        String resp=HttpClientUtil.post("https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal", header, params, entity);
        Map restMap=JsonUtils.parseObject(resp, Map.class);
        return (String) restMap.get("tenant_access_token");
    }

    public static List searchAppTable(String appId, String appSecret, String tableToken, String tableId, JSONArray filterbody, String page_token) {
        List result =new ArrayList();
        Client client =null;
        try {
            client = Client.newBuilder(appId, appSecret).build();
            String access_token = CRUDUtil.getAccessToken("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe");



            SearchAppTableRecordReqBody.Builder reqbody = SearchAppTableRecordReqBody.newBuilder()
                    .automaticFields(true);

            if(filterbody.size()>0){
                Condition[] conditions=new Condition[filterbody.size()];
                for(int i=0;i<filterbody.size();i++){
                    JSONObject obj=filterbody.getJSONObject(i);
                    conditions[i]=Condition.newBuilder()
                            .fieldName(obj.getString("fieldName"))
                            .operator(obj.getString("operator"))
                            .value(obj.getJSONArray("value").toArray(new String[0]))
                            .build();
                }
                reqbody.filter(FilterInfo.newBuilder()
                        .conjunction("and")
                        .conditions(conditions).build());
            }

            SearchAppTableRecordReq.Builder builder = SearchAppTableRecordReq.newBuilder()
                    .appToken(tableToken)
                    .tableId(tableId)
                    .pageSize(500)
                    .searchAppTableRecordReqBody(reqbody.build());
            if(page_token!=null){
                builder.pageToken(page_token);
            }
            SearchAppTableRecordReq req = builder.build();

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
            if(resp.getData().getHasMore().booleanValue()){
                result.addAll(searchAppTable(appId, appSecret, tableToken, tableId, filterbody, resp.getData().getPageToken()));
            }
        }catch (Exception e){
            e.printStackTrace();
        }finally {
            if (client != null) {

            }
        }
        return result;
    }


    public static String addRecord(String appId, String appSecret, String tableToken, String tableId, Map<String, Object> fields){
        Client client =null;
        String rest="";
        try {
            client = Client.newBuilder(appId, appSecret).build();

            // 创建请求对象
            CreateAppTableRecordReq req = CreateAppTableRecordReq.newBuilder()
                    .appToken(tableToken)
                    .tableId(tableId)
                    .appTableRecord(AppTableRecord.newBuilder()
                            .fields(fields)
                            .build())
                    .build();

            // 发起请求
            CreateAppTableRecordResp resp = client.bitable().appTableRecord().create(req);
            // 处理服务端错误
            if (!resp.success()) {
                System.out.println(String.format("code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                return "{\"code\": 400}";
            } else {
                ObjectNode jsonObject=JsonUtils.parseObject(Jsons.DEFAULT.toJson(resp.getData()));
                jsonObject.put("code", 0);
                System.out.println(jsonObject.toString());
                return jsonObject.toString();
            }
        }catch (Exception e){
            e.printStackTrace();
            return "{\"code\": 400}";
        }finally {
            if(client!=null){

            }
        }

    }

    public static String deleteRecord(String appId, String appSecret, String tableToken, String tableId, String recordId){
        Client client =null;
        String rest="";
        try {
            client = Client.newBuilder(appId, appSecret).build();
            DeleteAppTableRecordReq req = DeleteAppTableRecordReq.newBuilder()
                    .appToken(tableToken)
                    .tableId(tableId)
                    .recordId(recordId)
                    .build();

            // 发起请求
            DeleteAppTableRecordResp resp = client.bitable().appTableRecord().delete(req);
            if (!resp.success()) {
                System.out.println(String.format("code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                return "{\"code\": 400}";
            } else {
                ObjectNode jsonObject=JsonUtils.parseObject(Jsons.DEFAULT.toJson(resp.getData()));
                jsonObject.put("code", 0);
                System.out.println(jsonObject.toString());
                return jsonObject.toString();
            }
        }catch (Exception e) {
            e.printStackTrace();
            return "{\"code\": 400}";
        }
    }

    public static String updateRecord(String appId, String appSecret, String tableToken, String tableId, String recordId, Map<String, Object> fields){
        Client client =null;
        String rest="";
        try {
            client = Client.newBuilder(appId, appSecret).build();

            UpdateAppTableRecordReq req = UpdateAppTableRecordReq.newBuilder()
                    .appToken(tableToken)
                    .tableId(tableId)
                    .recordId(recordId)
                    .appTableRecord(AppTableRecord.newBuilder()
                            .fields(fields)
                            .build())
                    .build();
            String access_token = CRUDUtil.getAccessToken("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe");

            // 发起请求
            UpdateAppTableRecordResp resp = client.bitable().appTableRecord().update(req, RequestOptions.newBuilder()
                    .userAccessToken(access_token)
                    .build());

            if (!resp.success()) {
                System.out.println(String.format("code:%s,msg:%s,reqId:%s", resp.getCode(), resp.getMsg(), resp.getRequestId()));
                return "{\"code\": 400}";
            } else {
                ObjectNode jsonObject=JsonUtils.parseObject(Jsons.DEFAULT.toJson(resp.getData()));
                jsonObject.put("code", 0);
                System.out.println(jsonObject.toString());
                return jsonObject.toString();
            }
        }catch (Exception e) {
            e.printStackTrace();
            return "{\"code\": 400}";
        }
    }

    public static void main(String[] args) {
        /*
        JSONArray filterbody=new JSONArray();
        JSONObject obj=new JSONObject();
        obj.put("fieldName","最后更新时间");
        obj.put("operator","isGreater");
          List<String> values=new ArrayList();
              values.add("ExactDate");
              values.add("1702449755000");
        obj.put("value",values);
        filterbody.add(obj);
        List list= FeishuUtil.searchAppTable("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe","RtgCbfxuXasfn0sYJf3cyRAAnOf","tblVKfOLrxqCzm8R",filterbody,null);
        System.out.println(list.toArray().toString());
         */


        Map<String, Object> fields = new HashMap<>();
        fields.put("同步任务名", "张三22");
        //System.out.println(FeishuUtil.addRecord("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblVKfOLrxqCzm8R", fields));


        // System.out.println(FeishuUtil.deleteRecord("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblVKfOLrxqCzm8R", "recumCTTSaidfs"));
        System.out.println(CRUDUtil.updateRecord("cli_a2a2bdfecdfa500d", "AjQreHYBxvdnMXFIjSwe4e3wAbbOgzUe", "RtgCbfxuXasfn0sYJf3cyRAAnOf", "tblVKfOLrxqCzm8R","recumCVayIjxid", fields));




    }
}
