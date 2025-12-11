package com.zhugeio.etl.pipeline.main;

import com.zhugeio.etl.common.model.RawEvent;
import com.zhugeio.etl.common.model.output.*;
import com.zhugeio.etl.common.sink.DorisSink;
import com.zhugeio.etl.common.sink.DorisSinkConfig;
import com.zhugeio.etl.common.sink.DorisSinkFactory;
import com.zhugeio.etl.pipeline.config.Config;
import com.zhugeio.etl.pipeline.operator.dw.*;
import com.zhugeio.etl.pipeline.processor.DataRouterProcessFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * DW 层 ETL 主任务
 *
 * 功能:
 * 1. 从 Kafka 消费原始事件
 * 2. 多层异步富化 (IP/UA/Keyword/Device)
 * 3. 数据分流路由
 * 4. 写入 Doris 各维度表
 *
 * @author yiyy
 * @version 1.0
 */
public class DwJob {

    private static final Logger LOG = LoggerFactory.getLogger(DwJob.class);

    public static void main(String[] args) throws Exception {

        LOG.info("========================================");
        LOG.info("     DW ETL Pipeline Starting...       ");
        LOG.info("========================================");

        // 1. 打印配置信息（调试模式）
        if (Config.getBoolean(Config.DEBUG_ENABLED, false)) {
            Config.printConfig();
        }

        // 2. 创建执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 3. 配置执行环境
        configureEnvironment(env);

        // 4. 构建数据源
        DataStream<String> sourceStream = buildKafkaSource(env);

        // 5. JSON 解析为 RawEvent
        DataStream<RawEvent> rawEventStream = sourceStream
                .map(new JsonToRawEventMapFunction())
                .name("ParseJson")
                .uid("parse-json");

        // 6. 数据富化层（多层异步算子）
        DataStream<RawEvent> enrichedStream = buildEnrichmentPipeline(rawEventStream);

        // 7. 数据分流层
        SingleOutputStreamOperator<RawEvent> routedStream = enrichedStream
                .process(new DataRouterProcessFunction())
                .name("DataRouter")
                .uid("data-router");

        // 8. 提取侧输出流
        DataStream<UserInfo> userStream = routedStream
                .getSideOutput(DataRouterProcessFunction.USER_OUTPUT);

        DataStream<DeviceInfo> deviceStream = routedStream
                .getSideOutput(DataRouterProcessFunction.DEVICE_OUTPUT);

        DataStream<UserProperty> userPropertyStream = routedStream
                .getSideOutput(DataRouterProcessFunction.USER_PROPERTY_OUTPUT);

        DataStream<EventAll> eventAllStream = routedStream
                .getSideOutput(DataRouterProcessFunction.EVENT_ALL_OUTPUT);

        DataStream<EventAttr> eventAttrStream = routedStream
                .getSideOutput(DataRouterProcessFunction.EVENT_ATTR_OUTPUT);

        // 9. 写入 Doris
        sinkToDoris(userStream, deviceStream, userPropertyStream, eventAllStream, eventAttrStream);

        // 10. 执行任务
        LOG.info("========================================");
        LOG.info("     DW ETL Pipeline Executing...      ");
        LOG.info("========================================");

        env.execute("DW-ETL-Pipeline");
    }

    /**
     * 配置执行环境
     */
    private static void configureEnvironment(StreamExecutionEnvironment env) {
        // 并行度配置
        int parallelism = Config.getInt(Config.FLINK_PARALLELISM, 16);
        env.setParallelism(parallelism);
        LOG.info("并行度: {}", parallelism);

        // Checkpoint 配置
        long checkpointInterval = Config.getLong(Config.FLINK_CHECKPOINT_INTERVAL, 60000L);
        String checkpointPath = Config.getString(Config.FLINK_CHECKPOINT_PATH);

        env.enableCheckpointing(checkpointInterval, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(checkpointPath);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(checkpointInterval / 2);
        env.getCheckpointConfig().setCheckpointTimeout(600000); // 10分钟超时
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);

        LOG.info("Checkpoint间隔: {}ms", checkpointInterval);
        LOG.info("Checkpoint路径: {}", checkpointPath);

        // 重启策略
        env.setRestartStrategy(
                RestartStrategies.fixedDelayRestart(
                        3,  // 重启3次
                        Time.seconds(10)  // 每次间隔10秒
                )
        );

        LOG.info("重启策略: 固定延迟重启(3次, 10秒间隔)");
    }

    /**
     * 构建 Kafka 数据源
     */
    private static DataStream<String> buildKafkaSource(StreamExecutionEnvironment env) {
        // 支持两种配置方式
        String kafkaServers = Config.getString(Config.KAFKA_BOOTSTRAP_SERVERS,
                Config.getProp(Config.KAFKA_BROKERS));

        String kafkaTopic = Config.getString(Config.KAFKA_SOURCE_TOPIC,
                Config.getProp(Config.KAFKA_SOURCE_TOPIC));

        String kafkaGroupId = Config.getString(Config.KAFKA_GROUP_ID,
                Config.getProp(Config.KAFKA_GROUP_ID));

        LOG.info("Kafka配置:");
        LOG.info("  - Servers: {}", kafkaServers);
        LOG.info("  - Topic: {}", kafkaTopic);
        LOG.info("  - GroupId: {}", kafkaGroupId);

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaServers)
                .setTopics(kafkaTopic)
                .setGroupId(kafkaGroupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        return env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka-Source"
        ).uid("kafka-source");
    }

    /**
     * 构建数据富化流水线
     */
    private static DataStream<RawEvent> buildEnrichmentPipeline(DataStream<RawEvent> input) {

        LOG.info("构建数据富化流水线...");

        // 6.1 搜索关键字解析（必须最先，需要原始 referrer）
        DataStream<RawEvent> withKeyword = AsyncDataStream.unorderedWait(
                input,
                new SearchKeywordDualCacheAsyncOperator(
                        Config.getString(Config.KVROCKS_HOST),
                        Config.getInt(Config.KVROCKS_PORT),
                        Config.getBoolean(Config.KVROCKS_CLUSTER),
                        Config.getInt(Config.KVROCKS_LOCAL_CACHE_SIZE, 5000),
                        Config.getLong(Config.KVROCKS_LOCAL_CACHE_EXPIRE_MINUTES, 30L)
                ),
                Config.getLong(Config.OPERATOR_KEYWORD_TIMEOUT_MS, 5000L),
                TimeUnit.MILLISECONDS,
                Config.getInt(Config.OPERATOR_KEYWORD_CAPACITY, 100)
        ).name("SearchKeywordParse").uid("search-keyword-parse");

        LOG.info("  ✓ 搜索关键字解析算子已添加");

        // 6.2 IP 地理位置解析
        DataStream<RawEvent> withIpLocation = AsyncDataStream.unorderedWait(
                withKeyword,
                new IpLocationAsyncOperator(
                        Config.getString(Config.IP_DATABASE_PATH),
                        Config.getBoolean(Config.IP_DATABASE_RELOAD_ENABLED, true),
                        Config.getLong(Config.IP_DATABASE_RELOAD_INTERVAL_SECONDS, 300L),
                        Config.getBoolean(Config.HDFS_HA_ENABLED, false)
                ),
                Config.getLong(Config.OPERATOR_IP_TIMEOUT_MS, 60000L),
                TimeUnit.MILLISECONDS,
                Config.getInt(Config.OPERATOR_IP_CAPACITY, 100)
        ).name("IpLocationParse").uid("ip-location-parse");

        LOG.info("  ✓ IP地理位置解析算子已添加");

        // 6.3 User-Agent 解析
        DataStream<RawEvent> withUserAgent = AsyncDataStream.unorderedWait(
                withIpLocation,
                new UserAgentCachedAsyncOperator(
                        Config.getInt(Config.OPERATOR_UA_CACHE_SIZE, 10000),
                        Config.getLong(Config.OPERATOR_UA_CACHE_EXPIRE_MINUTES, 60L)
                ),
                Config.getLong(Config.OPERATOR_UA_TIMEOUT_MS, 10000L),
                TimeUnit.MILLISECONDS,
                Config.getInt(Config.OPERATOR_UA_CAPACITY, 100)
        ).name("UserAgentParse").uid("user-agent-parse");

        LOG.info("  ✓ User-Agent解析算子已添加");

        // 6.4 设备属性解析
        DataStream<RawEvent> enriched = AsyncDataStream.unorderedWait(
                withUserAgent,
                new DevicePropertyAsyncOperator(),
                Config.getLong(Config.OPERATOR_DEVICE_TIMEOUT_MS, 5000L),
                TimeUnit.MILLISECONDS,
                Config.getInt(Config.OPERATOR_DEVICE_CAPACITY, 100)
        ).name("DevicePropertyParse").uid("device-property-parse");

        LOG.info("  ✓ 设备属性解析算子已添加");
        LOG.info("数据富化流水线构建完成！");

        return enriched;
    }

    /**
     * 写入 Doris
     */
    private static void sinkToDoris(
            DataStream<UserInfo> userStream,
            DataStream<DeviceInfo> deviceStream,
            DataStream<UserProperty> userPropertyStream,
            DataStream<EventAll> eventAllStream,
            DataStream<EventAttr> eventAttrStream) {

        LOG.info("配置 Doris Sink...");

        String dorisFeNodes = Config.getString(Config.DORIS_FE_NODES);
        String dorisUsername = Config.getString(Config.DORIS_USERNAME);
        String dorisPassword = Config.getString(Config.DORIS_PASSWORD, "");
        String dorisDatabase = Config.getString(Config.DORIS_DATABASE);

        LOG.info("Doris配置:");
        LOG.info("  - FE节点: {}", dorisFeNodes);
        LOG.info("  - 用户名: {}", dorisUsername);
        LOG.info("  - 数据库: {}", dorisDatabase);

        // 9.1 用户信息表（部分列更新）
        DorisSinkConfig userInfoConfig = createPartialUpdateConfig(
                dorisFeNodes, dorisUsername, dorisPassword, dorisDatabase, "dwd_user_info");
        DorisSink<UserInfo> userInfoSink = DorisSinkFactory.create(userInfoConfig);
        userStream.sinkTo(userInfoSink)
                .name("UserInfoSink")
                .uid("user-info-sink");
        LOG.info("  ✓ 用户信息表 Sink 已添加");

        // 9.2 设备信息表（部分列更新）
        DorisSinkConfig deviceInfoConfig = createPartialUpdateConfig(
                dorisFeNodes, dorisUsername, dorisPassword, dorisDatabase, "dwd_device_info");
        DorisSink<DeviceInfo> deviceInfoSink = DorisSinkFactory.create(deviceInfoConfig);
        deviceStream.sinkTo(deviceInfoSink)
                .name("DeviceInfoSink")
                .uid("device-info-sink");
        LOG.info("  ✓ 设备信息表 Sink 已添加");

        // 9.3 用户属性表（部分列更新）
        DorisSinkConfig userPropertyConfig = createPartialUpdateConfig(
                dorisFeNodes, dorisUsername, dorisPassword, dorisDatabase, "dwd_user_property");
        DorisSink<UserProperty> userPropertySink = DorisSinkFactory.create(userPropertyConfig);
        userPropertyStream.sinkTo(userPropertySink)
                .name("UserPropertySink")
                .uid("user-property-sink");
        LOG.info("  ✓ 用户属性表 Sink 已添加");

        // 9.4 事件汇总表（高吞吐）
        DorisSinkConfig eventAllConfig = createHighThroughputConfig(
                dorisFeNodes, dorisUsername, dorisPassword, dorisDatabase, "dwd_event_all");
        DorisSink<EventAll> eventAllSink = DorisSinkFactory.create(eventAllConfig);
        eventAllStream.sinkTo(eventAllSink)
                .name("EventAllSink")
                .uid("event-all-sink");
        LOG.info("  ✓ 事件汇总表 Sink 已添加");

        // 9.5 事件明细表（高吞吐）
        DorisSinkConfig eventAttrConfig = createHighThroughputConfig(
                dorisFeNodes, dorisUsername, dorisPassword, dorisDatabase, "dwd_event_attr");
        DorisSink<EventAttr> eventAttrSink = DorisSinkFactory.create(eventAttrConfig);
        eventAttrStream.sinkTo(eventAttrSink)
                .name("EventAttrSink")
                .uid("event-attr-sink");
        LOG.info("  ✓ 事件明细表 Sink 已添加");

        LOG.info("Doris Sink 配置完成！");
    }

    /**
     * 创建部分列更新配置（用户表、设备表）
     */
    private static DorisSinkConfig createPartialUpdateConfig(
            String feNodes, String username, String password, String database, String table) {

        return DorisSinkConfig.builder()
                .feNodes(feNodes)
                .username(username)
                .password(password)
                .database(database)
                .table(table)
                .batchSize(Config.getInt(Config.DORIS_PARTIAL_UPDATE_BATCH_SIZE, 5000))
                .batchIntervalMs(Config.getLong(Config.DORIS_PARTIAL_UPDATE_BATCH_INTERVAL_MS, 30000L))
                .maxRetries(Config.getInt(Config.DORIS_PARTIAL_UPDATE_MAX_RETRIES, 5))
                .partialUpdate(true)
                .mergeType("MERGE")
                .strictMode(true)
                .maxFilterRatio("0")
                .labelPrefix("partial-update")
                .serializerType("jackson")
                .includeStrategy("NON_NULL")
                .build();
    }

    /**
     * 创建高吞吐配置（事件表）
     */
    private static DorisSinkConfig createHighThroughputConfig(
            String feNodes, String username, String password, String database, String table) {

        return DorisSinkConfig.builder()
                .feNodes(feNodes)
                .username(username)
                .password(password)
                .database(database)
                .table(table)
                .batchSize(Config.getInt(Config.DORIS_HIGH_THROUGHPUT_BATCH_SIZE, 50000))
                .batchIntervalMs(Config.getLong(Config.DORIS_HIGH_THROUGHPUT_BATCH_INTERVAL_MS, 5000L))
                .maxRetries(Config.getInt(Config.DORIS_HIGH_THROUGHPUT_MAX_RETRIES, 2))
                .partialUpdate(false)
                .strictMode(false)
                .maxFilterRatio("0.05")
                .loadMemLimit("8589934592")
                .labelPrefix("high-throughput")
                .serializerType("jackson")
                .includeStrategy("NON_NULL")
                .build();
    }
}