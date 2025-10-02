package com.sensor.nettyreceiver.handler;


import com.fasterxml.jackson.databind.ObjectMapper;
import com.sensor.nettyreceiver.model.SensorData;
import com.sensor.nettyreceiver.kafka.SensorKafkaProducer;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.mqtt.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

import static io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE;

@Slf4j
@Component
@ChannelHandler.Sharable
public class MqttMessageHandler extends SimpleChannelInboundHandler<MqttMessage> {

    @Autowired
    private SensorKafkaProducer kafkaSender;

//    @Autowired
//    private  ObjectMapper objectMapper; // JSON解析工具
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, MqttMessage msg) {
        MqttFixedHeader fixedHeader = msg.fixedHeader();
        switch (fixedHeader.messageType()) {
            // 1. 处理客户端连接请求（CONNECT）
            case CONNECT:
                handleConnect(ctx);
                break;
            // 2. 处理客户端发布消息（PUBLISH）
            case PUBLISH:
                handlePublish(ctx, (MqttPublishMessage) msg);
                break;
            // 3. 处理心跳请求（PINGREQ）
            case PINGREQ:
                handlePing(ctx);
                break;
            // 其他类型（如SUBSCRIBE、UNSUBSCRIBE）按需处理
            default:
                log.warn("不支持的MQTT消息类型：{}", fixedHeader.messageType());
                break;
        }
    }

    // 处理连接：返回连接确认（CONNACK）
    private void handleConnect(ChannelHandlerContext ctx) {

        // 1. 创建固定头部（消息类型为CONNACK，其他参数默认）
        MqttFixedHeader fixedHeader = new MqttFixedHeader(
                MqttMessageType.CONNACK,  // 消息类型：连接确认
                false,                    // 不保留
                MqttQoS.AT_MOST_ONCE,     // QoS级别
                false,                    // 不是遗嘱消息
                0                         // 剩余长度（由编码器自动计算，这里填0）
        );

        // 2. 创建可变头部（封装连接返回码）
        // 注意：MqttConnAckVariableHeader需要两个参数：返回码 + 是否会话存在（这里简单设为false）
        MqttConnAckVariableHeader variableHeader = new MqttConnAckVariableHeader(
                MqttConnectReturnCode.CONNECTION_ACCEPTED,  // 连接成功的返回码
                false                                        // 不使用会话复用
        );

        // 3. 用固定头部和可变头部创建CONNACK消息
        MqttConnAckMessage connAck = new MqttConnAckMessage(fixedHeader, variableHeader);

        // 4. 发送确认消息给客户端
        ctx.writeAndFlush(connAck);
        log.info("MQTT客户端已连接：{}", ctx.channel().remoteAddress());
    }

    // 处理发布消息：解析为SensorData，发送到Kafka
    private void handlePublish(ChannelHandlerContext ctx, MqttPublishMessage publishMsg) {
        try {
            // 1. 获取MQTT消息体（payload）
            byte[] payload = new byte[publishMsg.payload().readableBytes()];
            publishMsg.payload().readBytes(payload);
            String jsonData = new String(payload, StandardCharsets.UTF_8);
            log.info("收到MQTT消息：{}", jsonData);

            // 2. 转换为SensorData
            SensorData sensorData = objectMapper.readValue(jsonData, SensorData.class);

            // 3. 发送到Kafka
            kafkaSender.send( sensorData);
            log.info("MQTT消息已转发到Kafka：{}", sensorData.getDeviceId());

        } catch (Exception e) {
            log.error("MQTT消息处理失败", e);
        }
    }

    // 处理心跳：返回PONG响应
    private void handlePing(ChannelHandlerContext ctx) {
        MqttMessage pingResp = new MqttMessage(
                new MqttFixedHeader(MqttMessageType.PINGRESP, false, AT_MOST_ONCE, false, 0)
        );
        ctx.writeAndFlush(pingResp);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("MQTT连接异常", cause);
        ctx.close();
    }
}
