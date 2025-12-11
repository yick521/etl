package com.zhugeio.etl.pipeline.operator.dw;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import com.zhugeio.etl.common.model.RawEvent;
import com.zhugeio.etl.common.model.ua.UserAgentInfo;
import com.zhugeio.etl.common.util.ua.UserAgentParser;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * User-Agent解析异步算子 (带缓存版本)
 */
public class UserAgentCachedAsyncOperator extends RichAsyncFunction<RawEvent, RawEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(UserAgentCachedAsyncOperator.class);

    private transient UserAgentParser parser;
    private transient Cache<String, UserAgentInfo> uaCache;

    private final int cacheSize;
    private final long expireMinutes;

    public UserAgentCachedAsyncOperator() {
        this(10000, 60);  // 默认缓存1万条,1小时过期
    }

    public UserAgentCachedAsyncOperator(int cacheSize, long expireMinutes) {
        this.cacheSize = cacheSize;
        this.expireMinutes = expireMinutes;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();

        // 初始化UA解析器
        parser = new UserAgentParser();

        // 初始化Caffeine缓存
        uaCache = Caffeine.newBuilder()
                .maximumSize(cacheSize)
                .expireAfterWrite(expireMinutes, TimeUnit.MINUTES)
                .recordStats()  // 记录统计信息
                .build();

        LOG.info("[UA解析算子-{}] 初始化成功, 缓存大小={}, 过期时间={}分钟",
                subtaskIndex, cacheSize, expireMinutes);
    }

    @Override
    public void asyncInvoke(RawEvent input, ResultFuture<RawEvent> resultFuture) throws Exception {
        CompletableFuture.supplyAsync(() -> {
            String ua = input.getUa();

            if (ua == null || ua.trim().isEmpty()) {
                setDefaults(input);
                return input;
            }

            try {
                // 先查缓存
                UserAgentInfo uaInfo = uaCache.getIfPresent(ua);

                if (uaInfo == null) {
                    // 缓存未命中,解析UA
                    uaInfo = parser.parse(ua);
                    uaCache.put(ua, uaInfo);
                }

                // 填充到事件中
                fillEventWithUaInfo(input, uaInfo);

            } catch (Exception e) {
                LOG.error("UA解析失败: {}", ua, e);
                setDefaults(input);
            }

            return input;

        }).whenComplete((result, throwable) -> {
            if (throwable != null) {
                resultFuture.completeExceptionally(throwable);
            } else {
                resultFuture.complete(Collections.singleton(result));
            }
        });
    }

    private void fillEventWithUaInfo(RawEvent event, UserAgentInfo uaInfo) {
        event.setOsName(uaInfo.getOsName());
        event.setOsVersion(uaInfo.getOsVersion());
        event.setBrowserName(uaInfo.getBrowserName());
        event.setBrowserVersion(uaInfo.getBrowserVersion());
        event.setDeviceType(uaInfo.getDeviceType());

        if (event.getBrand() == null || event.getBrand().isEmpty()) {
            event.setBrand(uaInfo.getDeviceBrand());
        }
        if (event.getModel() == null || event.getModel().isEmpty()) {
            event.setModel(uaInfo.getDeviceModel());
        }
    }

    private void setDefaults(RawEvent event) {
        event.setOsName("Unknown");
        event.setOsVersion("");
        event.setBrowserName("Unknown");
        event.setBrowserVersion("");
        event.setDeviceType("Unknown");
    }

    @Override
    public void close() throws Exception {
        if (uaCache != null) {
            // 打印缓存统计
            CacheStats stats = uaCache.stats();
            LOG.info("[UA解析算子] 缓存统计: 命中率={}, 请求数={}, 命中数={}, 未命中数={}, 淘汰数={}",
                    String.format("%.2f%%", stats.hitRate() * 100),
                    stats.requestCount(),
                    stats.hitCount(),
                    stats.missCount(),
                    stats.evictionCount());

            uaCache.invalidateAll();
        }
    }
}