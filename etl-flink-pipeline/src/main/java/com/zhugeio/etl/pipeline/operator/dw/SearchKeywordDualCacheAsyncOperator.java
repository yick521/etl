package com.zhugeio.etl.pipeline.operator.dw;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.zhugeio.etl.common.client.kvrocks.KvrocksClient;
import com.zhugeio.etl.common.model.RawEvent;
import com.zhugeio.etl.common.model.kw.BaiduKeyword;
import com.zhugeio.etl.common.util.kw.SearchKeywordParser;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * 百度关键字解析异步算子 (双层缓存版本)
 *
 * 缓存策略:
 * L1: Caffeine本地缓存 (热点数据,毫秒级)
 * L2: KVRocks分布式缓存 (共享数据,跨并行度)
 * L3: 实时解析 (兜底)
 *
 * 优势:
 * 1. 极致性能:本地缓存命中无网络开销
 * 2. 高可用:KVRocks失败自动降级
 * 3. 节省成本:减少KVRocks网络请求
 */
public class SearchKeywordDualCacheAsyncOperator extends RichAsyncFunction<RawEvent, RawEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(SearchKeywordDualCacheAsyncOperator.class);

    private transient SearchKeywordParser parser;
    private transient KvrocksClient kvrocksClient;
    private transient Cache<String, BaiduKeyword> localCache;

    private final String kvrocksHost;
    private final int kvrocksPort;
    private final boolean isCluster;
    private final String keyPrefix;

    // 本地缓存配置
    private final int localCacheSize;
    private final long localCacheExpireMinutes;

    // 统计信息
    private transient long l1Hits;      // 本地缓存命中
    private transient long l2Hits;      // KVRocks缓存命中
    private transient long l3Hits;      // 实时解析
    private transient long errorCount;

    public SearchKeywordDualCacheAsyncOperator(
            String kvrocksHost,
            int kvrocksPort,
            boolean isCluster,
            int localCacheSize,
            long localCacheExpireMinutes) {
        this.kvrocksHost = kvrocksHost;
        this.kvrocksPort = kvrocksPort;
        this.isCluster = isCluster;
        this.keyPrefix = "sk:";
        this.localCacheSize = localCacheSize;
        this.localCacheExpireMinutes = localCacheExpireMinutes;
    }

    public SearchKeywordDualCacheAsyncOperator(String kvrocksHost, int kvrocksPort, boolean isCluster) {
        this(kvrocksHost, kvrocksPort, isCluster, 5000, 30);  // 默认5000条,30分钟
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();

        // 初始化关键字解析器
        parser = new SearchKeywordParser();

        // 初始化本地缓存 (L1)
        localCache = Caffeine.newBuilder()
                .maximumSize(localCacheSize)
                .expireAfterWrite(localCacheExpireMinutes, TimeUnit.MINUTES)
                .recordStats()
                .build();

        // 初始化KVRocks客户端 (L2)
        kvrocksClient = new KvrocksClient(kvrocksHost, kvrocksPort, isCluster);
        kvrocksClient.init();

        if (kvrocksClient.testConnection()) {
            LOG.info("[关键字解析算子-{}] 双层缓存初始化成功: L1(本地)={}, L2(KVRocks)={}:{}",
                    subtaskIndex, localCacheSize, kvrocksHost, kvrocksPort);
        } else {
            LOG.warn("[关键字解析算子-{}] KVRocks连接失败,仅使用本地缓存", subtaskIndex);
        }

        // 初始化统计
        l1Hits = 0;
        l2Hits = 0;
        l3Hits = 0;
        errorCount = 0;
    }

    @Override
    public void asyncInvoke(RawEvent input, ResultFuture<RawEvent> resultFuture) throws Exception {
        String referrer = input.getReferrer();

        if (referrer == null || referrer.trim().isEmpty()) {
            setDefaults(input);
            resultFuture.complete(Collections.singleton(input));
            return;
        }

        // L1: 先查本地缓存
        BaiduKeyword localCached = localCache.getIfPresent(referrer);
        if (localCached != null) {
            l1Hits++;
            input.setSearchKeyword(localCached.getKeyword());
            input.setSearchEngine(localCached.getSearchEngine());
            resultFuture.complete(Collections.singleton(input));
            return;
        }

        // L2: 异步查询KVRocks
        String cacheKey = keyPrefix + referrer;

        kvrocksClient.asyncGet(cacheKey)
                .thenCompose(cachedValue -> {
                    if (cachedValue != null && !cachedValue.isEmpty()) {
                        // KVRocks缓存命中
                        l2Hits++;
                        BaiduKeyword keyword = parseCacheValue(cachedValue, referrer);

                        // 写入本地缓存
                        localCache.put(referrer, keyword);

                        return CompletableFuture.completedFuture(keyword);
                    } else {
                        // L3: 实时解析
                        l3Hits++;
                        BaiduKeyword keyword = parser.parse(referrer);

                        // 写入本地缓存
                        localCache.put(referrer, keyword);

                        // 异步写入KVRocks (不等待)
                        if (keyword.isParsed()) {
                            String cacheValue = buildCacheValue(keyword);
                            kvrocksClient.asyncSet(cacheKey, cacheValue)
                                    .exceptionally(ex -> {
                                        LOG.debug("KVRocks写入失败: {}", ex.getMessage());
                                        return null;
                                    });
                        }

                        return CompletableFuture.completedFuture(keyword);
                    }
                })
                .thenAccept(keyword -> {
                    input.setSearchKeyword(keyword.getKeyword());
                    input.setSearchEngine(keyword.getSearchEngine());
                    resultFuture.complete(Collections.singleton(input));
                })
                .exceptionally(ex -> {
                    // 降级处理
                    errorCount++;
                    LOG.error("KVRocks查询失败,降级为直接解析: {}", referrer, ex);

                    try {
                        l3Hits++;
                        BaiduKeyword keyword = parser.parse(referrer);
                        localCache.put(referrer, keyword);
                        input.setSearchKeyword(keyword.getKeyword());
                        input.setSearchEngine(keyword.getSearchEngine());
                    } catch (Exception e) {
                        LOG.error("关键字解析失败: {}", referrer, e);
                        setDefaults(input);
                    }

                    resultFuture.complete(Collections.singleton(input));
                    return null;
                });
    }

    private BaiduKeyword parseCacheValue(String cacheValue, String originalUrl) {
        try {
            String[] parts = cacheValue.split("\\|", 2);
            if (parts.length == 2) {
                return new BaiduKeyword(parts[1], parts[0], originalUrl);
            }
        } catch (Exception e) {
            LOG.debug("解析缓存值失败: {}", cacheValue);
        }
        return new BaiduKeyword("", "unknown", originalUrl);
    }

    private String buildCacheValue(BaiduKeyword keyword) {
        return keyword.getSearchEngine() + "|" + keyword.getKeyword();
    }

    private void setDefaults(RawEvent event) {
        event.setSearchKeyword("");
        event.setSearchEngine("unknown");
    }

    @Override
    public void close() throws Exception {
        if (kvrocksClient != null) {
            kvrocksClient.shutdown();
        }

        if (localCache != null) {
            // 打印统计信息
            long totalRequests = l1Hits + l2Hits + l3Hits;
            double l1Rate = totalRequests > 0 ? (double) l1Hits / totalRequests * 100 : 0;
            double l2Rate = totalRequests > 0 ? (double) l2Hits / totalRequests * 100 : 0;
            double l3Rate = totalRequests > 0 ? (double) l3Hits / totalRequests * 100 : 0;

            com.github.benmanes.caffeine.cache.stats.CacheStats stats = localCache.stats();

            LOG.info("[关键字解析算子] 双层缓存统计: " +
                            "总请求={}, L1命中={} ({:.2f}%), L2命中={} ({:.2f}%), L3解析={} ({:.2f}%), " +
                            "错误={}, Caffeine命中率={:.2f}%",
                    totalRequests, l1Hits, l1Rate, l2Hits, l2Rate, l3Hits, l3Rate,
                    errorCount, stats.hitRate() * 100);

            localCache.invalidateAll();
        }
    }
}