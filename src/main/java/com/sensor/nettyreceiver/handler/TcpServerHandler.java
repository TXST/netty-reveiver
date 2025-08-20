package com.sensor.nettyreceiver.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sensor.nettyreceiver.kafka.SensorKafkaProducer;
import com.sensor.nettyreceiver.model.SensorData;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.CharsetUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * 集成Kafka的TCP处理器：接收数据后发送到Kafka
 */
@Slf4j
@Component  // 交给Spring管理，才能注入KafkaProducer
@ChannelHandler.Sharable
public class TcpServerHandler extends SimpleChannelInboundHandler<String> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    // 注入Kafka生产者
    @Autowired
    private SensorKafkaProducer kafkaProducer;

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, String jsonData) {
        try {
            // 1. 解析JSON为SensorData
            SensorData data = objectMapper.readValue(jsonData, SensorData.class);
            log.info("TCP接收数据：{}", data);

            // 2. 发送到Kafka
            kafkaProducer.send(data);

            // 3. 响应客户端
            ctx.writeAndFlush("TCP接收并发送到Kafka成功：" + data.getDeviceId() + "\n");
        } catch (Exception e) {
            log.error("TCP数据处理失败：{}，原始数据：{}", e.getMessage(), jsonData);
            ctx.writeAndFlush("解析失败：" + e.getMessage() + "\n");
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("TCP连接异常", cause);
        ctx.close();
    }
}
