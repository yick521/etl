package com.zhugeio.etl.pipeline.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.io.*;
import java.util.Properties;

/**
 * 全局配置类
 * <p>
 * 特点:
 * 1. 静态加载配置文件
 * 2. 类型安全的配置读取
 * 3. 默认值支持
 * 4. 配置验证
 */
public class Config {

    private static final Logger LOG = LoggerFactory.getLogger(Config.class);

    // ========== 原有配置 Key ==========
    public static final String FRONT_DB_FILE = "front_db.properties";
    public static final String KAFKA_BROKERS = "kafka.brokers";
    public static final String KAFKA_SOURCE_TOPIC = "kafka.sourceTopic";
    public static final String KAFKA_GROUP_ID = "kafka.group.id";
    public static final String STATIS_TOPIC = "statisTopic";
    public static final String QUALITY_TOPIC = "qualityTopic";
    public static final String JEDIS_FILE = "data_quality_redis.properties";
    public static final String DEBUG_TOPIC = "debugTopic";
    public static final String PRIVATE_KEY = "privateKey";
    public static final String ACESS_DATA_TIMEOUT_SECONDS = "acess_data_timeout_seconds";
    public static final String ACESS_DATA_TIME_SECONDS = "acess_data_time_seconds";
    public static final String ENCRYPTION_SECRET_PATH = "encryption_secret_path";
    public static final String ROOT_SECRET_PATH = "root_secret_path";
    public static final String WORKER_SECRET_PATH = "worker_secret_path";
    public static final String PRIVATE_KEY_PATH = "private_key_path";
    public static final String SM2_PRIKEY = "sm2_priKey";
    public static final String SM4_PRIKEY_PATH = "sm4_priKey_path";
    public static final String ENCRYPTION_TYPE = "encryption_type";
    public static final String SPARK_UI_ENABLED = "spark.ui.enabled";
    public static final String APPKEYS_AND_PARTITIONS = "appkeys.and.partitions";

    // ========== 配置文件名 ==========
    public static final String CONFIG_FILE = "config.properties";

    // ========== Flink 配置 Key ==========
    public static final String FLINK_PARALLELISM = "flink.parallelism";
    public static final String FLINK_CHECKPOINT_INTERVAL = "flink.checkpoint.interval";
    public static final String FLINK_CHECKPOINT_PATH = "flink.checkpoint.path";
    public static final String FLINK_SAVEPOINT_PATH = "flink.savepoint.path";

    // ========== Kafka 新增配置 Key ==========
    public static final String KAFKA_BOOTSTRAP_SERVERS = "kafka.bootstrap.servers";
    public static final String KAFKA_AUTO_OFFSET_RESET = "kafka.auto.offset.reset";
    public static final String KAFKA_MAX_POLL_RECORDS = "kafka.max.poll.records";

    // ========== KVRocks 配置 Key ==========
    public static final String KVROCKS_HOST = "kvrocks.host";
    public static final String KVROCKS_PORT = "kvrocks.port";
    public static final String KVROCKS_CLUSTER = "kvrocks.cluster";
    public static final String KVROCKS_PASSWORD = "kvrocks.password";
    public static final String KVROCKS_TIMEOUT = "kvrocks.timeout";
    public static final String KVROCKS_LOCAL_CACHE_SIZE = "kvrocks.local.cache.size";
    public static final String KVROCKS_LOCAL_CACHE_EXPIRE_MINUTES = "kvrocks.local.cache.expire.minutes";

    // ========== IP 数据库配置 Key ==========
    public static final String IP_DATABASE_PATH = "ip.database.path";
    public static final String IP_DATABASE_RELOAD_ENABLED = "ip.database.reload.enabled";
    public static final String IP_DATABASE_RELOAD_INTERVAL_SECONDS = "ip.database.reload.interval.seconds";
    public static final String HDFS_HA_ENABLED = "hdfs.ha.enabled";
    public static final String HDFS_NAMESERVICE = "hdfs.nameservice";

    // ========== Doris 配置 Key ==========
    public static final String DORIS_FE_NODES = "doris.fe.nodes";
    public static final String DORIS_USERNAME = "doris.username";
    public static final String DORIS_PASSWORD = "doris.password";
    public static final String DORIS_DATABASE = "doris.database";

    // Doris 部分列更新配置
    public static final String DORIS_PARTIAL_UPDATE_BATCH_SIZE = "doris.partial.update.batch.size";
    public static final String DORIS_PARTIAL_UPDATE_BATCH_INTERVAL_MS = "doris.partial.update.batch.interval.ms";
    public static final String DORIS_PARTIAL_UPDATE_MAX_RETRIES = "doris.partial.update.max.retries";

    // Doris 高吞吐配置
    public static final String DORIS_HIGH_THROUGHPUT_BATCH_SIZE = "doris.high.throughput.batch.size";
    public static final String DORIS_HIGH_THROUGHPUT_BATCH_INTERVAL_MS = "doris.high.throughput.batch.interval.ms";
    public static final String DORIS_HIGH_THROUGHPUT_MAX_RETRIES = "doris.high.throughput.max.retries";

    // ========== 算子配置 Key ==========
    public static final String OPERATOR_KEYWORD_TIMEOUT_MS = "operator.keyword.timeout.ms";
    public static final String OPERATOR_KEYWORD_CAPACITY = "operator.keyword.capacity";

    public static final String OPERATOR_IP_TIMEOUT_MS = "operator.ip.timeout.ms";
    public static final String OPERATOR_IP_CAPACITY = "operator.ip.capacity";

    public static final String OPERATOR_UA_TIMEOUT_MS = "operator.ua.timeout.ms";
    public static final String OPERATOR_UA_CAPACITY = "operator.ua.capacity";
    public static final String OPERATOR_UA_CACHE_SIZE = "operator.ua.cache.size";
    public static final String OPERATOR_UA_CACHE_EXPIRE_MINUTES = "operator.ua.cache.expire.minutes";

    public static final String OPERATOR_DEVICE_TIMEOUT_MS = "operator.device.timeout.ms";
    public static final String OPERATOR_DEVICE_CAPACITY = "operator.device.capacity";

    // ========== 监控配置 Key ==========
    public static final String METRICS_REPORTER = "metrics.reporter";
    public static final String METRICS_REPORTER_PROMETHEUS_PORT = "metrics.reporter.prometheus.port";

    // ========== 调试配置 Key ==========
    public static final String DEBUG_ENABLED = "debug.enabled";
    public static final String DEBUG_PRINT_SAMPLE_RATE = "debug.print.sample.rate";

    // ========== 配置存储 ==========
    private static final Properties properties = new Properties();

    // 静态初始化块 - 加载配置
    static {
        try (InputStream input = Config.class.getClassLoader().getResourceAsStream(CONFIG_FILE)) {
            if (input != null) {
                properties.load(input);
                LOG.info("配置文件加载成功: {}", CONFIG_FILE);
            } else {
                throw new RuntimeException("无法找到配置文件: " + CONFIG_FILE);
            }
        } catch (IOException e) {
            throw new RuntimeException("加载配置文件失败: " + CONFIG_FILE, e);
        }
    }


    /**
     * 获取配置项（原有方法）
     */
    public static String getProp(String key) {
        return properties.getProperty(key);
    }

    /**
     * 获取配置项（带默认值，原有方法）
     */
    public static String getProp(String key, String defaultValue) {
        return properties.getProperty(key, defaultValue);
    }

    /**
     * 获取整数配置（原有方法）
     */
    public static int getInt(String key) {
        String value = properties.getProperty(key);
        if (value == null) {
            throw new RuntimeException("配置项 " + key + " 不存在");
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new RuntimeException("配置项 " + key + " 不是有效的整数: " + value, e);
        }
    }

    /**
     * 读取资源文件第一行（原有方法）
     */
    public static String readResource(String filename) {
        try (BufferedReader ir = new BufferedReader(new InputStreamReader(Config.class.getClassLoader().getResourceAsStream(filename)))) {
            return ir.readLine();
        } catch (IOException e) {
            throw new RuntimeException("读取资源文件失败: " + filename, e);
        }
    }

    /**
     * 读取外部文件第一行（原有方法）
     */
    public static String readFile(String filename) {
        try (BufferedReader ir = new BufferedReader(new InputStreamReader(new FileInputStream(filename)))) {
            return ir.readLine();
        } catch (IOException e) {
            throw new RuntimeException("读取文件失败: " + filename, e);
        }
    }

    // ========== 新增方法 ==========

    /**
     * 获取字符串配置
     */
    public static String getString(String key) {
        String value = properties.getProperty(key);
        if (value == null) {
            throw new RuntimeException("配置项不存在: " + key);
        }
        return value.trim();
    }

    /**
     * 获取字符串配置（带默认值）
     */
    public static String getString(String key, String defaultValue) {
        String value = properties.getProperty(key);
        return value != null ? value.trim() : defaultValue;
    }

    /**
     * 获取整数配置（带默认值）
     */
    public static int getInt(String key, int defaultValue) {
        String value = properties.getProperty(key);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            LOG.warn("配置项 {} 格式错误,使用默认值: {}", key, defaultValue);
            return defaultValue;
        }
    }

    /**
     * 获取长整数配置
     */
    public static long getLong(String key) {
        String value = getString(key);
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new RuntimeException("配置项 " + key + " 不是有效的长整数: " + value, e);
        }
    }

    /**
     * 获取长整数配置（带默认值）
     */
    public static long getLong(String key, long defaultValue) {
        String value = properties.getProperty(key);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            LOG.warn("配置项 {} 格式错误,使用默认值: {}", key, defaultValue);
            return defaultValue;
        }
    }

    /**
     * 获取布尔配置
     */
    public static boolean getBoolean(String key) {
        String value = getString(key);
        return Boolean.parseBoolean(value);
    }

    /**
     * 获取布尔配置（带默认值）
     */
    public static boolean getBoolean(String key, boolean defaultValue) {
        String value = properties.getProperty(key);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        return Boolean.parseBoolean(value.trim());
    }

    /**
     * 获取双精度配置
     */
    public static double getDouble(String key) {
        String value = getString(key);
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw new RuntimeException("配置项 " + key + " 不是有效的浮点数: " + value, e);
        }
    }

    /**
     * 获取双精度配置（带默认值）
     */
    public static double getDouble(String key, double defaultValue) {
        String value = properties.getProperty(key);
        if (value == null || value.trim().isEmpty()) {
            return defaultValue;
        }
        try {
            return Double.parseDouble(value.trim());
        } catch (NumberFormatException e) {
            LOG.warn("配置项 {} 格式错误,使用默认值: {}", key, defaultValue);
            return defaultValue;
        }
    }

    /**
     * 读取资源文件全部内容
     */
    public static String readResourceAll(String filename) {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(Config.class.getClassLoader().getResourceAsStream(filename)))) {

            if (reader == null) {
                throw new RuntimeException("资源文件不存在: " + filename);
            }

            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line).append("\n");
            }
            return sb.toString();

        } catch (IOException e) {
            throw new RuntimeException("读取资源文件失败: " + filename, e);
        }
    }

    /**
     * 检查配置项是否存在
     */
    public static boolean hasKey(String key) {
        return properties.containsKey(key);
    }

    /**
     * 打印所有配置 (脱敏处理)
     */
    public static void printConfig() {
        LOG.info("========== 当前配置 ==========");
        properties.forEach((key, value) -> {
            String keyStr = key.toString();
            String valueStr = value.toString();

            // 脱敏处理
            if (keyStr.toLowerCase().contains("password") ||
                    keyStr.toLowerCase().contains("secret")) {
                valueStr = "******";
            }

            LOG.info("{} = {}", keyStr, valueStr);
        });
        LOG.info("==============================");
    }
}