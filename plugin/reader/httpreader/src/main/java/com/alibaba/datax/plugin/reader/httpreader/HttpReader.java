package com.alibaba.datax.plugin.reader.httpreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.JSONPath;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.time.DateFormatUtils;
import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.apache.http.HttpStatus;
import org.apache.http.StatusLine;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.conn.ssl.SSLConnectionSocketFactory;
import org.apache.http.conn.ssl.TrustSelfSignedStrategy;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.ssl.SSLContextBuilder;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.OAEPParameterSpec;
import javax.crypto.spec.PSource;
import javax.crypto.spec.SecretKeySpec;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLContext;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class HttpReader
        extends Reader
{
    private static final Logger log = LoggerFactory.getLogger(HttpReader.class);
    // 匹配 ${变量名}
    private static final Pattern VAR_PATTERN = Pattern.compile("\\$\\{([^}]+)\\}");

    public static class Job
            extends Reader.Job
    {
        private Configuration originConfig = null;

        @Override
        public void init()
        {
            this.originConfig = this.getPluginJobConf();
        }

        @Override
        public void destroy()
        {
            //
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            List<Configuration> result = new ArrayList<>();
            result.add(this.originConfig);
            return result;
        }
    }

    public static class Task
            extends Reader.Task
    {
        //===== 全局停止标记，当writer发送记录异常时，终止分页循环
        private volatile boolean stopPaging = false;

        //===== 分页配置实体 =====
        private static final class PageConfig
        {
            final String sizeKey;
            final String indexKey;
            final int initialSize;
            final int initialIndex;

            PageConfig(String sizeKey, String indexKey, int initialSize, int initialIndex)
            {
                this.sizeKey = sizeKey;
                this.indexKey = indexKey;
                this.initialSize = initialSize;
                this.initialIndex = initialIndex;
            }

            static PageConfig defaultConfig()
            {
                return new PageConfig(Key.PAGE_SIZE, Key.PAGE_INDEX, 50, 1);
            }
        }

        //分页默认值
        private static final int DEFAULT_PAGE_INDEX = 1;
        private static final int DEFAULT_PAGE_SIZE = 50;

        private Configuration readerSliceConfig = null;
        private URIBuilder uriBuilder;
        private HttpHost proxy;
        private String username;
        private String password;
        private String proxyAuth;
        // 存储preRequest提取的全局变量
        private Map<String, String> preRequestVariableMap = new HashMap<>();

        //==== 分页查询参数map =====
        // 区分原有uriBuilder的url查询参数；POST场景分页参数放到requestBody中
        private Map<String,Object> pageQueryParamMap = new HashMap<>();

        @Override
        public void init()
        {
            this.readerSliceConfig = this.getPluginJobConf();
            this.username = readerSliceConfig.getString(Key.USERNAME, null);
            this.password = readerSliceConfig.getString(Key.PASSWORD, null);
            Configuration conn =
                    readerSliceConfig.getListConfiguration(Key.CONNECTION).get(0);
            uriBuilder = new URIBuilder(URI.create(conn.getString(Key.URL)));

            if (conn.getString(Key.PROXY, null) != null) {
                // set proxy
                createProxy(conn.getConfiguration(Key.PROXY));
            }

            Map<String, Object> requestParams =
                    readerSliceConfig.getMap(Key.REQUEST_PARAMETERS, new HashMap<>());
            // 渲染url参数里的变量
            requestParams.forEach((k, v) -> uriBuilder.setParameter(k, renderVariable(v.toString(), preRequestVariableMap)));

        }

        @Override
        public void destroy()
        {
            //
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            // 第一步：执行前置 preRequest，提取token等变量
            try {
                executePreRequest();
            } catch (Exception e) {
                throw DataXException.asDataXException(HttpReaderErrorCode.ILLEGAL_VALUE, "preRequest前置请求执行失败：" + e.getMessage(), e);
            }

            // ======== 分页判断逻辑 =========
            boolean isPage = readerSliceConfig.getBool(Key.IS_PAGE, false);
            if(isPage){
                processPagedRequest(recordSender);
            }else{
                //原有单次读取逻辑
                getRecords(recordSender);
            }

        }

        /**
         * 分页循环主逻辑
         */
        private void processPagedRequest(RecordSender recordSender)
        {
            PageConfig pageConfig = getPageConfig();
            int pageSize = pageConfig.initialSize;
            int pageIndex = pageConfig.initialIndex;

            while(!Thread.currentThread().isInterrupted() && !stopPaging){ //增加线程中断检测
                //设置当前页号、页大小
                pageQueryParamMap.put(pageConfig.sizeKey, pageSize);
                pageQueryParamMap.put(pageConfig.indexKey, pageIndex);

                log.info("分页请求，pageIndex={},pageSize={}",pageIndex,pageSize);
                int realPageCount;
                try {
                    realPageCount = getRecords(recordSender);
                }catch (Exception e){
                    log.error("分页读取或者发送记录发生异常，终止分页采集",e);
                    stopPaging = true;
                    break;
                }

                //终止条件：本页返回行数 < pageSize，代表没有更多数据
                if(realPageCount < pageSize){
                    log.info("分页读取结束，本页返回{}，小于pageSize{}，退出分页循环",realPageCount,pageSize);
                    break;
                }

                // sleep保护接口
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("分页循环被中断，停止读取后续页面");
                    stopPaging = true;
                    break;
                }

                pageIndex ++;
            }
            if(stopPaging){
                log.warn("检测到停止标记，分页采集提前终止");
            }
        }

        /**
         * 解析pageParams配置，适配DataX Configuration
         */
        private PageConfig getPageConfig()
        {
            Configuration pageParamsConf = readerSliceConfig.getConfiguration(Key.PAGE_PARAMS);
            if(pageParamsConf == null){
                return PageConfig.defaultConfig();
            }
            Map<String,Object> indexConfigMap;
            Object indexObj = pageParamsConf.get(Key.PAGE_INDEX);
            if(indexObj instanceof Map){
                indexConfigMap = (Map<String, Object>) indexObj;
            }else{
                indexConfigMap = new HashMap<>();
            }

            Map<String,Object> sizeConfigMap;
            Object sizeObj = pageParamsConf.get(Key.PAGE_SIZE);
            if(sizeObj instanceof Map){
                sizeConfigMap = (Map<String, Object>) sizeObj;
            }else{
                sizeConfigMap = new HashMap<>();
            }

            String sizeKey = (String)sizeConfigMap.getOrDefault("key",Key.PAGE_SIZE);
            String indexKey = (String)indexConfigMap.getOrDefault("key",Key.PAGE_INDEX);
            int initSize = Integer.parseInt(sizeConfigMap.getOrDefault("value",DEFAULT_PAGE_SIZE).toString());
            int initIndex = Integer.parseInt(indexConfigMap.getOrDefault("value",DEFAULT_PAGE_INDEX).toString());

            return new PageConfig(sizeKey,indexKey,initSize,initIndex);
        }


        public int getRecords(RecordSender recordSender) {
            String method = readerSliceConfig.getString(Key.METHOD, "get");
            CloseableHttpResponse response;
            try {

                //===== 分页参数合并到请求参数中！！=====
                // 这里区分GET和POST：
                // GET：把pageQueryParamMap放入uriBuilder参数；
                // POST：把分页参数合并进requestBody；
                mergePageParams(method);

                response = createCloseableHttpResponse(method);
                StatusLine statusLine = response.getStatusLine();
                if (statusLine.getStatusCode() != HttpStatus.SC_OK) {
                    response.getEntity().getContent().close();
                    throw new IOException(statusLine.getReasonPhrase());
                }
                HttpEntity entity = response.getEntity();

                String encoding = readerSliceConfig.getString(Key.ENCODING, null);
                Charset charset;
                if (encoding != null) {
                    charset = Charset.forName(encoding);
                }
                else {
                    charset = StandardCharsets.UTF_8;
                }

                String json = EntityUtils.toString(entity, charset);

                JSONArray jsonArray = null;
                String key = readerSliceConfig.get(Key.RESULT_KEY, null);
                Object object;
                if (key != null) {
                    object = JSONPath.eval(json, key);
                }
                else {
                    object = JSON.parse(json);
                }

                // 需要判断返回的结果仅仅是一条记录还是多条记录，如果是一条记录，则是一个map
                // 否则是一个array
                if (object instanceof JSONArray) {
                    jsonArray = JSON.parseArray(object.toString());
                }
                else if (object instanceof JSONObject) {
                    jsonArray = new JSONArray();
                    jsonArray.add(object);
                }

                if (jsonArray == null || jsonArray.isEmpty()) {
                    // empty result
                    log.info("响应数据解析后为空，无数据可发送");
                    return 0;
                }

                // 1. 先取出column原始List（元素可能是String / Map）
                List<?> rawColumnList = readerSliceConfig.getList("column", List.class);
                if (rawColumnList == null || rawColumnList.isEmpty()) {
                    throw DataXException.asDataXException(
                            HttpReaderErrorCode.REQUIRED_VALUE,
                            "The parameter [" + Key.COLUMN + "] is not set."
                    );
                }

                // 最终存储解析后的JSONPath字符串
                List<String> jsonPathList = new ArrayList<>();

                // 2. 遍历兼容两种格式
                for (Object item : rawColumnList) {
                    if (item instanceof String) {
                        // 格式1：纯字符串的字段名
                        String fieldName = (String) item;
                        jsonPathList.add(fieldName);
                    } else if (item instanceof Map) {
                        // 格式2：对象Map（对应{"name":"id","jsonPath":"$.id", "type":"string"}）
                        Map<String, String> colMap = (Map<String, String>) item;
                        String jsonPath = String.valueOf(colMap.get("jsonPath"));
                        jsonPathList.add(jsonPath);
                    } else {
                        throw DataXException.asDataXException(
                                HttpReaderErrorCode.ILLEGAL_VALUE,
                                "column配置仅支持字符串或对象格式，非法元素：" + item
                        );
                    }
                }

                Record record;
                JSONObject jsonObject = jsonArray.getJSONObject(0);
                if (jsonPathList.size() == 1 && "*".equals(jsonPathList.get(0))) {
                    // 没有给定key的情况下，提取JSON的第一层key作为字段处理
                    jsonPathList.remove(0);
                    for (Object obj : jsonObject.keySet()) {
                        jsonPathList.add(String.valueOf(obj));
                    }
                }

                // 首先检查所有字段是否存在
                /*log.info("字段列表：{}", jsonPathList);
                log.info("jsonObject：{}", jsonObject);
                for (String k : jsonPathList) {
                    if (!JSONPath.contains(jsonObject, k)) {
                        throw DataXException.asDataXException(
                                HttpReaderErrorCode.ILLEGAL_VALUE,
                                "您尝试从结果中获取key为 '" + k + "'的结果，但实际结果中不存在该key值"
                        );
                    }
                }*/

                //预处理：去除jsonPath开头的 "$."，因为jsonObject已经是单条记录对象
                List<String> fixedJsonPathList = new ArrayList<>();
                for(String path : jsonPathList){
                    if(path.startsWith("$.")){
                        fixedJsonPathList.add(path.substring(2));
                    }else{
                        fixedJsonPathList.add(path);
                    }
                }

                for (int i = 0; i < jsonArray.size(); i++) {
                    jsonObject = jsonArray.getJSONObject(i);
                    record = recordSender.createRecord();
                    //for (String k : jsonPathList) {
                    for (String k : fixedJsonPathList) {
                        //Object v = JSONPath.eval(jsonObject, k);
                        Object v;
                        try {
                            v = JSONPath.eval(jsonObject, k);
                        } catch (Exception e) {
                            // key不存在 /解析异常，直接赋值null
                            v = null;
                        }

                        String valStr;
                        if (v == null) {
                            valStr = null;
                        } else if (v instanceof String) {
                            // 纯字符串直接取值，不序列化，去除多余双引号
                            valStr = (String) v;
                        } else {
                            // 数字/布尔/嵌套对象再序列化
                            valStr = JSON.toJSONString(v);
                        }
                        record.addColumn(new StringColumn(valStr));
                    }
                    recordSender.sendToWriter(record);
                }
                //返回本页行数
                return jsonArray.size();
            } catch (URISyntaxException | IOException e) {
                throw DataXException.asDataXException(
                        HttpReaderErrorCode.ILLEGAL_VALUE, e.getMessage()
                );
            }
        }

        /**
         * 将分页参数合并到请求；GET放url参数；POST放到body；
         */
        private void mergePageParams(String method) throws URISyntaxException
        {
            if(pageQueryParamMap == null || pageQueryParamMap.isEmpty()){
                return;
            }
            if("GET".equalsIgnoreCase(method)){
                for(Map.Entry<String,Object> entry : pageQueryParamMap.entrySet()){
                    uriBuilder.setParameter(entry.getKey(), entry.getValue().toString());
                }
            }
            //POST场景：分页参数会在createCloseableHttpResponse内部渲染body变量时合并；
            //注意：原有renderVariable支持变量渲染，这里我们把分页参数放到preRequestVariableMap，让原有变量渲染逻辑接管
            //技巧：利用你原有代码的 ${xxx}变量渲染能力，把分页参数放入preRequestVariableMap；
            /*for(Map.Entry<String,Object> entry : pageQueryParamMap.entrySet()){
                preRequestVariableMap.put(entry.getKey(), entry.getValue().toString());
            }*/
        }


        // ==================== 新增1：变量渲染工具 ====================
        private String renderVariable(String source, Map<String, String> vars) {
            if (source == null || source.isEmpty() || vars == null || vars.isEmpty()) {
                return source;
            }

            Matcher matcher = VAR_PATTERN.matcher(source);
            StringBuffer sb = new StringBuffer();
            while (matcher.find()) {
                String varKey = matcher.group(1);
                String realVal = vars.getOrDefault(varKey, matcher.group(0));
                matcher.appendReplacement(sb, Matcher.quoteReplacement(realVal));
            }
            matcher.appendTail(sb);
            return sb.toString();
        }

        // ==================== 新增2：执行preRequest前置登录 ====================
        private void executePreRequest() throws Exception {
            System.out.println("开始执行前置请求");
            // 未配置preRequest直接跳过
            Configuration preConf = readerSliceConfig.getConfiguration(Key.PRE_REQUEST);
            if (preConf == null) {
                return;
            }
            String prUrl = preConf.getString(Key.PR_URL);
            String prMethod = preConf.getString(Key.PR_METHOD, "POST");
            Map<String, Object> extractRules = preConf.getMap(Key.EXTRACT, new HashMap<>());

            Map<String, Object> prHeadersRaw = preConf.getMap(Key.PR_HEADERS, new HashMap<>());
            formatQueryParams(prHeadersRaw);

            Map<String, Object> prBodyMap = preConf.getMap(Key.PR_BODY, new HashMap<>());
            formatQueryParams(prBodyMap);
            String prBodyRaw = JSON.toJSONString(prBodyMap);
            // 渲染前置请求体内的变量
            String renderPrBody = renderVariable(prBodyRaw, preRequestVariableMap);

            // 渲染前置请求头内的变量
            Map<String, String> renderPrHeaders = new HashMap<>();
            prHeadersRaw.forEach((k, v) -> renderPrHeaders.put(k, renderVariable(v.toString(), preRequestVariableMap)));

            // 根据前置请求的查询参数，渲染前置请求的url
            URIBuilder preRequestUrlBuilder = new URIBuilder(prUrl);

            Map<String, Object> prQueryParams =
                    preConf.getMap(Key.PR_QUERY, new HashMap<>());

            formatQueryParams(prQueryParams);

            String prSignRule = (String) prQueryParams.getOrDefault(Key.PR_SIGN_RULE, null);
            String prSecretKey = (String) prQueryParams.getOrDefault(Key.PR_SECRET_KEY, null);
            // 不配 secretKey 时，用 client_secret 的明文作为签名密钥
            if (StringUtils.isEmpty(prSecretKey)) {
                prSecretKey = getStringValue(prQueryParams, "client_secret");
            }
            // pubKey 在 genSignature 内会被 remove，这里先取出来（加密阶段还要用）
            String prPubKey = getStringValue(prQueryParams, "pubKey");

            if (prSignRule != null && StringUtils.isNotEmpty(prSecretKey) && !prQueryParams.isEmpty()) {
                String signature = genSignature(prSignRule, prSecretKey, prQueryParams);
                prQueryParams.put("signature", signature);
            }

            // 用友高级版：签名用明文，发送用密文（对应 Test.java 第 16 行）
            if ("用友高级版".equals(prSignRule) && StringUtils.isNotEmpty(prSecretKey)) {
                if (StringUtils.isEmpty(prPubKey)) {
                    throw new IOException("用友高级版需要在查询参数中配置 pubKey");
                }
                prQueryParams.put("client_secret", pubEncrypt(prPubKey, prSecretKey));
            }


            // 渲染url参数里的变量
            prQueryParams.forEach((k, v) -> preRequestUrlBuilder.setParameter(k, renderVariable(v.toString(), preRequestVariableMap)));

            // 发起http请求
            CloseableHttpClient client = createCloseableHttpClient();
            CloseableHttpResponse resp;
            if ("GET".equalsIgnoreCase(prMethod)) {
                //URIBuilder ub = new URIBuilder(prUrl);
                // 复用已经拼接好带全部参数的preRequestUrlBuilder
                HttpGet get = new HttpGet(preRequestUrlBuilder.build());
                renderPrHeaders.forEach(get::setHeader);
                resp = client.execute(get);
            } else {
                HttpPost post = new HttpPost(preRequestUrlBuilder.build());
                renderPrHeaders.forEach(post::setHeader);
                StringEntity entity = new StringEntity(renderPrBody == null ? "{}" : renderPrBody, StandardCharsets.UTF_8);
                post.setEntity(entity);
                resp = client.execute(post);
            }

            int statusCode = resp.getStatusLine().getStatusCode();
            String respText = EntityUtils.toString(resp.getEntity(), StandardCharsets.UTF_8);
            resp.close();
            client.close();

            if (statusCode != HttpStatus.SC_OK) {
                throw new IOException("preRequest接口调用失败，状态码：" + statusCode + " 响应内容：" + respText);
            }
            log.info("[preRequest] 接口调用成功");

            // JSONPath提取变量存入缓存
            for (Map.Entry<String, Object> entry : extractRules.entrySet()) {
                String varName = entry.getKey();
                String jsonPath = String.valueOf(entry.getValue());
                Object val = JSONPath.eval(respText, jsonPath);
                if (val != null) {
                    preRequestVariableMap.put(varName, val.toString());
                } else {
                    log.warn("[preRequest] 变量 {} 路径 {} 未匹配到数据", varName, jsonPath);
                }
            }
        }
        private void createProxy(Configuration proxyConf)
        {
            String host = proxyConf.getString(Key.HOST);
            this.proxyAuth = proxyConf.getString(Key.AUTH);
            if (host.startsWith("socks")) {
                throw DataXException.asDataXException(
                        HttpReaderErrorCode.NOT_SUPPORT, "sockes 代理暂时不支持"
                );
            }
            URI uri = URI.create(host);
            this.proxy = new HttpHost(uri.getHost(), uri.getPort(), uri.getScheme());
        }

        private CloseableHttpResponse createCloseableHttpResponse(String method)
                throws URISyntaxException, IOException
        {
            Map<String, Object> headersRaw = readerSliceConfig.getMap(Key.HEADERS, new HashMap<>());
            // 渲染header里的${xxx}变量
            Map<String, String> renderHeaders = new HashMap<>();
            headersRaw .forEach((k, v) -> renderHeaders.put(k, renderVariable(v.toString(), preRequestVariableMap)));

            CloseableHttpClient httpClient;
            CloseableHttpResponse response;
            if ("get".equalsIgnoreCase(method)) {
                HttpGet request = new HttpGet(uriBuilder.build());
                renderHeaders.forEach(request::setHeader);
                httpClient = createCloseableHttpClient();

                RequestConfig config = RequestConfig.custom()
                        .setProxy(proxy)
                        .build();
                request.setConfig(config);
                response = httpClient.execute(request);
            }
            else if ("post".equalsIgnoreCase(method)) {
                HttpPost request = new HttpPost(uriBuilder.build());
                // 渲染body变量
                String requestBodyRaw = readerSliceConfig.getString(Key.REQUEST_BODY);
                String renderBody = renderVariable(requestBodyRaw, preRequestVariableMap);

                JSONObject bodyJson;
                if (renderBody != null && renderBody.trim().length() > 0) {
                    bodyJson = JSON.parseObject(renderBody);
                } else {
                    bodyJson = new JSONObject();
                }

                // =========核心：自动合并分页参数到body根节点 =========
                if (pageQueryParamMap != null && !pageQueryParamMap.isEmpty()) {
                    for (Map.Entry<String, Object> entry : pageQueryParamMap.entrySet()) {
                        bodyJson.put(entry.getKey(), entry.getValue());
                    }
                    log.debug("已自动合并分页参数到post body:{}", JSON.toJSONString(pageQueryParamMap));
                }

                //重新序列化为json字符串
                String finalBodyStr = JSON.toJSONString(bodyJson);

                // 用友高级版：signature = SHA256(client_id + 实际发送的body + pubKey, pubKey)，放在header
                if ("用友高级版".equals(renderHeaders.get("signature"))) {
                    String clientId = renderHeaders.get("client_id");
                    String pubKey = renderHeaders.get("pubKey");
                    if (StringUtils.isEmpty(clientId) || StringUtils.isEmpty(pubKey)) {
                        throw new IOException("用友高级版业务签名需要在 headers 中配置 client_id 和 pubKey");
                    }
                    try {
                        renderHeaders.put("signature", sha256WithSalt(clientId + finalBodyStr + pubKey, pubKey));
                    } catch (Exception e) {
                        throw new IOException("用友高级版业务签名失败：" + e.getMessage(), e);
                    }
                    // 公钥只参与签名，不随请求发送
                    renderHeaders.remove("pubKey");
                }

                HttpEntity requestEntity = new StringEntity(finalBodyStr, Charset.forName("UTF-8"));
                request.setEntity(requestEntity);

                renderHeaders.forEach(request::setHeader);

                httpClient = createCloseableHttpClient();
                RequestConfig config = RequestConfig.custom()
                        .setProxy(proxy)
                        .build();
                request.setConfig(config);
                response = httpClient.execute(request);
            }
            else {
                throw DataXException.asDataXException(
                        HttpReaderErrorCode.ILLEGAL_VALUE, "不支持的请求模式: " + method
                );
            }
            return response;
        }

        private CloseableHttpClient createCloseableHttpClient()
        {
            HttpClientBuilder httpClientBuilder = HttpClients.custom();
            CredentialsProvider provider = null;
            if (this.password != null) {
                httpClientBuilder = HttpClientBuilder.create();
                // setup BasicAuth
                provider = new BasicCredentialsProvider();
                // Create the authentication scope
                HttpHost target = new HttpHost(uriBuilder.getHost(), uriBuilder.getPort());
                AuthScope scope = new AuthScope(target);
                // Create credential pair
                UsernamePasswordCredentials credentials = new UsernamePasswordCredentials(this.username, this.password);
                // Inject the credentials
                provider.setCredentials(scope, credentials);
                // Set the default credentials provider
            }

            if (this.proxyAuth != null) {
                String[] up = this.proxyAuth.split(":");
                provider = new BasicCredentialsProvider();
                if (up.length == 1) {
                    provider.setCredentials(new AuthScope(this.proxy), new UsernamePasswordCredentials(up[0], null));
                }
                if (up.length == 2) {
                    provider.setCredentials(new AuthScope(this.proxy), new UsernamePasswordCredentials(up[0], up[1]));
                }
            }
            if (provider != null) {
                httpClientBuilder.setDefaultCredentialsProvider(provider);
            }
            httpClientBuilder.setSSLSocketFactory(ignoreSSLErrors());

            return httpClientBuilder.build();
        }

        private SSLConnectionSocketFactory ignoreSSLErrors()
        {
            try {
                // use the TrustSelfSignedStrategy to allow Self Signed Certificates
                SSLContext sslContext = SSLContextBuilder
                        .create()
                        .loadTrustMaterial(new TrustSelfSignedStrategy())
                        .build();

                // we can optionally disable hostname verification.
                // if you don't want to further weaken the security, you don't have to include this.
                HostnameVerifier allowAllHosts = new NoopHostnameVerifier();

                // create an SSL Socket Factory to use the SSLContext with the trust self signed certificate strategy
                // and allow all hosts verifier.
                return new SSLConnectionSocketFactory(sslContext, allowAllHosts);
            }
            catch (NoSuchAlgorithmException | KeyStoreException | KeyManagementException e) {
                e.printStackTrace();
                return null;
            }
        }

        public void formatQueryParams(Map<String, Object> queryParams){
            if(queryParams == null || queryParams.isEmpty()){
                return;
            }

            if (queryParams.containsKey(Key.PR_NONCE) && queryParams.get(Key.PR_NONCE) != null) {
                queryParams.put(Key.PR_NONCE, UUID.randomUUID().toString());
            }

            if(queryParams.containsKey("timestamp")
                    && queryParams.get("timestamp") != null){
                if("${__timestamp__}".equals(queryParams.get("timestamp"))){
                    queryParams.put("timestamp", String.valueOf(System.currentTimeMillis()));
                } else if("${__datetime__}".equals(queryParams.get("timestamp"))){
                    queryParams.put("timestamp", DateFormatUtils.format(System.currentTimeMillis(), "yyyy-MM-dd HH:mm:ss"));
                } else if("${__date__}".equals(queryParams.get("timestamp"))){
                    queryParams.put("timestamp", DateFormatUtils.format(System.currentTimeMillis(), "yyyy-MM-dd"));
                }
            }

        }

        public String formatTimestamp(String timestamp){
            if(StringUtils.isNotEmpty(timestamp)){
                return timestamp.replace("%", " ");
            }
            return timestamp;
        }
        public String genSignature(String signRule, String secretKey, Map<String, Object> queryParams){
            String signature = null;

            // 用友获取token的请求参数中只保留appKey、 timestamp、signature
            if("用友旗舰版".equals(signRule)){
                try {

                    queryParams.remove("secretKey");

                    TreeMap<String, Object> sortedParamMap = new TreeMap<>();
                    for(Map.Entry<String, Object> entry : queryParams.entrySet()){
                        String key = entry.getKey();
                        if("appKey".equals(key) || "timestamp".equals(key)){
                            sortedParamMap.put(key, entry.getValue());
                        }
                    }

                    // 使用appKey和timestamp生成签名
                    StringBuilder sb = new StringBuilder();
                    for(Map.Entry<String, Object> entry : sortedParamMap.entrySet()){
                        sb.append(entry.getKey()).append(entry.getValue());
                    }

                    // 1、HMAC-SHA256计算签名
                    Mac mac = Mac.getInstance("HmacSHA256");
                    SecretKeySpec keySpec = new SecretKeySpec(secretKey.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
                    mac.init(keySpec);
                    byte[] hmacBytes = mac.doFinal(sb.toString().getBytes(StandardCharsets.UTF_8));

                    // 2、Base64 编码
                    String base64Str = Base64.encodeBase64String(hmacBytes);

                    // 3、URL 编码
                    signature = URLEncoder.encode(base64Str, StandardCharsets.UTF_8.name());
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }else if("用友高级版".equals(signRule)){
                // 用友 BIP 高级版(NCCloud)：signature = SHA256(clientId + clientSecret + pubKey + salt(pubKey))
                try {
                    String clientId = getStringValue(queryParams, "client_id");
                    if (StringUtils.isEmpty(clientId)) {
                        clientId = getStringValue(queryParams, "appKey");   // 兼容用 appKey 配 client_id 的写法
                    }
                    String clientSecret = StringUtils.isNotEmpty(secretKey)
                            ? secretKey
                            : getStringValue(queryParams, "client_secret");
                    String pubKey = getStringValue(queryParams, "pubKey");

                    if (StringUtils.isEmpty(clientId) || StringUtils.isEmpty(clientSecret) || StringUtils.isEmpty(pubKey)) {
                        throw new IllegalArgumentException("用友高级版签名缺少 client_id/client_secret/pubKey");
                    }

                    signature = sha256WithSalt(clientId + clientSecret + pubKey, pubKey);

                    // 本地密钥只参与签名，不随请求发送（与旗舰版 remove secretKey 保持一致）
                    queryParams.remove("secretKey");
                    queryParams.remove("clientSecret");
                    queryParams.remove("pubKey");
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
            return signature;
        }

        private String getStringValue(Map<String, Object> map, String key) {
            Object v = map == null ? null : map.get(key);
            return v == null ? null : String.valueOf(v);
        }

        /**
         * 与 用友高级版 的 SHA256Util.getSHA256(str, key) 完全一致：
         * 用 key 作种子生成 16 字节盐 → Base64(去换行) → 拼到明文尾部 → SHA-256 → 小写十六进制
         */
        private String sha256WithSalt(String str, String key) throws Exception {
            byte[] salt = new byte[16];
            SecureRandom random = SecureRandom.getInstance("SHA1PRNG");
            random.setSeed(key.getBytes(StandardCharsets.UTF_8));
            random.nextBytes(salt);
            String saltString = Base64.encodeBase64String(salt).replaceAll("\r|\n", "");

            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest((str + saltString).getBytes(StandardCharsets.UTF_8));

            StringBuilder hex = new StringBuilder();
            for (byte b : digest) {
                String h = Integer.toHexString(b & 0xFF);
                if (h.length() == 1) {
                    hex.append('0');
                }
                hex.append(h);
            }
            return hex.toString();
        }

        /** RSA 分块大小：2048 位密钥 + OAEP-SHA256，与 test 项目 Encryption.pubEncrypt 保持一致 */
        private static final int RSA_MAX_ENCRYPT_BLOCK = 117;

        private String pubEncrypt(String pubKey, String src) throws Exception {
            byte[] keyBytes = Base64.decodeBase64(pubKey);
            PublicKey publicKey = KeyFactory.getInstance("RSA")
                    .generatePublic(new X509EncodedKeySpec(keyBytes));

            Cipher cipher = Cipher.getInstance("RSA/ECB/OAEPWithSHA-256AndMGF1Padding");
            cipher.init(Cipher.ENCRYPT_MODE, publicKey,
                    new OAEPParameterSpec("SHA-256", "MGF1", new MGF1ParameterSpec("SHA-256"), PSource.PSpecified.DEFAULT));

            byte[] data = src.getBytes(StandardCharsets.UTF_8);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            int offset = 0;
            while (offset < data.length) {
                int len = Math.min(RSA_MAX_ENCRYPT_BLOCK, data.length - offset);
                out.write(cipher.doFinal(data, offset, len));
                offset += len;
            }
            return Base64.encodeBase64String(out.toByteArray());
        }

    }
}
