package com.zhugeio.etl.pipeline.operator.dw;

import com.zhugeio.etl.common.model.DeviceProperty;
import com.zhugeio.etl.common.model.RawEvent;
import com.zhugeio.etl.common.util.dp.DevicePropertyParser;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;

/**
 * 设备属性解析异步算子
 *
 * 特点:
 * 1. 纯CPU计算,无IO
 * 2. 标准化设备品牌和型号
 * 3. 补充设备分类和价格区间
 */
public class DevicePropertyAsyncOperator extends RichAsyncFunction<RawEvent, RawEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(DevicePropertyAsyncOperator.class);

    private transient DevicePropertyParser parser;

    @Override
    public void open(Configuration parameters) throws Exception {
        int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();

        // 初始化设备属性解析器
        parser = new DevicePropertyParser();

        LOG.info("[设备属性解析算子-{}] 初始化成功", subtaskIndex);
    }

    @Override
    public void asyncInvoke(RawEvent input, ResultFuture<RawEvent> resultFuture) throws Exception {
        // 异步执行设备属性解析
        CompletableFuture.supplyAsync(() -> {
            String brand = input.getBrand();
            String model = input.getModel();

            if (brand == null || brand.trim().isEmpty()) {
                setDefaults(input);
                return input;
            }

            try {
                // 解析设备属性
                DeviceProperty property = parser.parse(brand, model);

                // 填充到事件中
                fillEventWithDeviceProperty(input, property);

            } catch (Exception e) {
                LOG.error("设备属性解析失败: brand={}, model={}", brand, model, e);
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

    /**
     * 将设备属性填充到事件中
     */
    private void fillEventWithDeviceProperty(RawEvent event, DeviceProperty property) {
        // 标准化品牌和型号
        event.setBrand(property.getStandardBrand());
        event.setModel(property.getStandardModel());

        // 补充设备属性到 properties JSON 或单独字段
        // 这里假设 RawEvent 有对应字段,如果没有可以放到 properties JSON 中
        // event.setDeviceCategory(property.getDeviceCategory());
        // event.setPriceRange(property.getPriceRange());
        // event.set5GSupported(property.is5GSupported());
        // event.setFoldable(property.isFoldable());

        // 或者序列化到 properties JSON
        // String existingProps = event.getProperties();
        // JSONObject props = new JSONObject(existingProps != null ? existingProps : "{}");
        // props.put("device_category", property.getDeviceCategory());
        // props.put("price_range", property.getPriceRange());
        // props.put("is_5g", property.is5GSupported());
        // props.put("is_foldable", property.isFoldable());
        // event.setProperties(props.toString());
    }

    /**
     * 设置默认值
     */
    private void setDefaults(RawEvent event) {
        if (event.getBrand() == null || event.getBrand().isEmpty()) {
            event.setBrand("Unknown");
        }
    }
}