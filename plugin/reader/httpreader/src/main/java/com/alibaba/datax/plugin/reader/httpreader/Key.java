package com.alibaba.datax.plugin.reader.httpreader;

public class Key
{
    // 获取返回json的那个key值
    public static final String RESULT_KEY = "resultKey";
    // 连接信息
    public static final String CONNECTION = "connection";
    // 配置连接代理
    public static final String PROXY = "proxy";
    // 代理地址
    public static final String HOST = "host";
    // 代理认证信息，格式为 username:password
    public static final String AUTH = "auth";
    // 请求的地址
    public static final String URL = "url";
    //请求体
    public static final String REQUEST_BODY = "body";
    // 接口认证帐号
    public static final String USERNAME = "username";
    // 接口认证密码
    public static final String PASSWORD = "password";
    // 接口认证token
    public static final String TOKEN = "token";
    // 接口请求参数
    public static final String REQUEST_PARAMETERS = "reqParams";
    // 请求的定制头信息
    public static final String HEADERS = "headers";
    // 请求超时参数，单位为秒
    public static final String TIMEOUT_SEC = "timeout";
    // 请求方法，仅支持get，post两种模式
    public static final String METHOD = "method";
    // 结果集编码，默认为UTF8
    public static final String ENCODING = "encoding";
    // 要获取的字段，即json中的key，key值允许包含子路径，比如 info.user.age
    public static final String COLUMN = "column";

    // 字段类型，是扁平化还是嵌套类型
    public static final String COLUMN_TYPE = "columnType";

    // ========== 新增 preRequest 相关常量 ==========
    // 前置请求
    public static final String PRE_REQUEST = "preRequest";
    // 前置请求URL
    public static final String PR_URL = "url";
    // 前置请求方法，仅支持get，post两种模式
    public static final String PR_METHOD = "method";
    // 前置请求头信息
    public static final String PR_HEADERS = "headers";
    // 前置请求体参数
    public static final String PR_BODY = "body";
    // 前置请求查询参数
    public static final String PR_QUERY = "query";
    // 前置请求提取字段
    public static final String EXTRACT = "extract";

    // 前置请求签名规则
    public static final String PR_SIGN_RULE = "signature";
    // 前置请求签名密钥
    public static final String PR_SECRET_KEY = "secretKey";

    // 前置请求随机防重字符串
    public static final String PR_NONCE = "nonce";

    //===== 分页相关常量 =====
    public static final String IS_PAGE = "isPage";
    public static final String PAGE_PARAMS = "pageParams";
    public static final String PAGE_SIZE = "pageSize";
    public static final String PAGE_INDEX = "pageIndex";
}
