package ztn.monitor.utils;

import org.apache.http.*;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.util.EntityUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class HttpClientUtil {

    // 从5，改为30，半分钟
    private static final Integer CONNECTION_TIMEOUT = 3000 * 1000; //设置连接超时时间，单位毫秒
    // 从20，到120
    private static final Integer SO_TIMEOUT = 1200 * 1000; //请求获取数据的超时时间，单位毫秒
    // 从500，到3000
    private static final Integer CONN_MANAGER_TIMEOUT = 30000;//设置从connect Manager获取Connection 超时时间，单位毫秒
    private static final String HTTP = "http";
    private static final String HTTPS = "https";
   // private static SSLConnectionSocketFactory sslsf = null;
    private static PoolingHttpClientConnectionManager cm = null;

    private static String remoteIp = "";

    public static String getRemoteIp() {
        return remoteIp;
    }

    public static void setRemoteIp(String remoteIp) {
        HttpClientUtil.remoteIp = remoteIp;
    }



    public static String post(String  url, Map<String, String> params, Map<String, String> header, HttpEntity entity) {
        String result = "";
        CloseableHttpClient httpClient = null;
        try {
            httpClient = getHttpClient();
            HttpPost httpPost = new HttpPost(url);
            // 设置头信息
            if (header!=null&&header.size()>0) {
                for (Map.Entry<String, String> entry : header.entrySet()) {
                    httpPost.addHeader(entry.getKey(), entry.getValue());
                }
            }
            List<NameValuePair> formParams = new ArrayList<>();
            // 设置请求参数
            if (params!=null&&params.size()>0) {
                //params.put("remoteIp", remoteIp);
                for (Map.Entry<String, String> entry : params.entrySet()) {
                    //给参数赋值
                    formParams.add(new BasicNameValuePair(entry.getKey(), entry.getValue()));
                }
                UrlEncodedFormEntity urlEncodedFormEntity = new UrlEncodedFormEntity(formParams, Consts.UTF_8);
                httpPost.setEntity(urlEncodedFormEntity);
            }
            // 设置实体 优先级高
            if (entity != null) {
                httpPost.setEntity(entity);
            }
            HttpResponse httpResponse = httpClient.execute(httpPost);
            int statusCode = httpResponse.getStatusLine().getStatusCode();
            if (statusCode == HttpStatus.SC_OK) {
                HttpEntity resEntity = httpResponse.getEntity();
                result = EntityUtils.toString(resEntity);
            } else {
                readHttpResponse(httpResponse);
            }
        } catch (Exception e) {
           throw new RuntimeException("请求发送失败，URL:"+url+",params:"+ params);
        } finally {
            if (httpClient != null) {
                try {
                    httpClient.close();
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }
        return result;
    }

    public static String get(String  url, Map<String, String> params, Map<String, String> header) {
        String result = "";
        CloseableHttpClient httpClient = null;
        try {
            HttpGet httpGet = null;
            List<NameValuePair> formParams = new ArrayList<>();
            // 设置请求参数
            if (params!=null&&params.size()>0) {
                //params.put("remoteIp", remoteIp);
                for (Map.Entry<String, String> entry : params.entrySet()) {
                    //给参数赋值
                    formParams.add(new BasicNameValuePair(entry.getKey(), entry.getValue()));
                }
                UrlEncodedFormEntity urlEncodedFormEntity = new UrlEncodedFormEntity(formParams, Consts.UTF_8);
                url += "?"+EntityUtils.toString(urlEncodedFormEntity);
                httpGet = new HttpGet(url);
            }else {
                httpGet = new HttpGet(url);
            }
            // 设置头信息
            if (header!=null&&header.size()>0) {
                for (Map.Entry<String, String> entry : header.entrySet()) {
                    httpGet.addHeader(entry.getKey(), entry.getValue());
                }
            }
            httpClient = getHttpClient();
            HttpResponse httpResponse = httpClient.execute(httpGet);
            int statusCode = httpResponse.getStatusLine().getStatusCode();
            if (statusCode == HttpStatus.SC_OK) {
                HttpEntity resEntity = httpResponse.getEntity();
                result = EntityUtils.toString(resEntity);
            } else {
                readHttpResponse(httpResponse);
            }
        } catch (Exception e) {
            throw new RuntimeException("请求发送失败，URL:"+url+",params:"+ params);
        } finally {
            if (httpClient != null) {
                try {
                    httpClient.close();
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }
        return result;
    }

    public static CloseableHttpClient getHttpClient() {
        RequestConfig config = RequestConfig.custom()
                .setConnectTimeout(CONNECTION_TIMEOUT)
                .setConnectionRequestTimeout(CONN_MANAGER_TIMEOUT)
                .setSocketTimeout(SO_TIMEOUT).build();
        CloseableHttpClient httpClient = HttpClients.custom()
                //.setSSLSocketFactory(sslsf)
                .setConnectionManager(cm)
                .setDefaultRequestConfig(config)
                .build();
        return httpClient;
    }
    public static String readHttpResponse(HttpResponse httpResponse)
            throws ParseException, IOException {
        StringBuilder builder = new StringBuilder();
        // 获取响应消息实体
        HttpEntity entity = httpResponse.getEntity();
        // 响应状态
        builder.append("status:" + httpResponse.getStatusLine());
        builder.append("headers:");
        HeaderIterator iterator = httpResponse.headerIterator();
        while (iterator.hasNext()) {
            builder.append("\t" + iterator.next());
        }
        // 判断响应实体是否为空
        if (entity != null) {
            String responseString = EntityUtils.toString(entity);
            builder.append("response length:" + responseString.length());
            builder.append("response content:" + responseString.replace("\r\n", ""));
        }
        return builder.toString();
    }

    public static void main(String[] args) {

    }
}
