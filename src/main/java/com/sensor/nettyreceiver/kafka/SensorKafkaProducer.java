package com.sensor.nettyreceiver.kafka;

import com.sensor.nettyreceiver.model.SensorData;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;
import java.util.concurrent.CompletableFuture;

/**
 * 基于CompletableFuture的Kafka生产者
 */
@Slf4j
@Component
public class SensorKafkaProducer {

    @Resource
    private KafkaTemplate<String, SensorData> kafkaTemplate;

    @Value("${spring.kafka.topics.sensor-data}")
    private String TOPIC;

    /**
     * 发送数据到Kafka（使用CompletableFuture处理回调）
     */
    public void send(SensorData data) {
        // 用sendAsync替代send，返回CompletableFuture（非阻塞）
        CompletableFuture<SendResult<String, SensorData>> future =
                kafkaTemplate.send(TOPIC, data);

        // 处理发送结果（成功/失败回调）
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                // 发送成功
                log.info("Kafka发送成功：deviceId={}, offset={}",
                        data.getDeviceId(),
                        result.getRecordMetadata().offset());
            } else {
                // 发送失败
                log.error("Kafka发送失败：deviceId={}, 原因={}",
                        data.getDeviceId(),
                        ex.getMessage());
                // 失败处理：可添加重试、本地缓存等逻辑
            }
        });
    }
}


