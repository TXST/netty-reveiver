package com.sensor.nettyreceiver.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sensor.nettyreceiver.kafka.SensorKafkaProducer;
import com.sensor.nettyreceiver.model.SensorData;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.*;
import io.netty.util.CharsetUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;

/**
 * HTTP数据处理器：接收POST请求的JSON数据，解析为SensorData并打印
 */
@Slf4j
@Component
@ChannelHandler.Sharable
public class HttpServerHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Autowired
    private SensorKafkaProducer kafkaProducer;

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
        try {
            // 1. 只处理POST请求
            if (request.method() != HttpMethod.POST) {
                sendResponse(ctx, "仅支持POST请求");
                return;
            }

            // 2. 读取请求体（JSON数据）
            ByteBuf content = request.content();
            String jsonData = content.toString(CharsetUtil.UTF_8);

            // 3. 解析JSON为SensorData
            SensorData data = objectMapper.readValue(jsonData, SensorData.class);
            log.info("HTTP接收数据：{}", data);

            kafkaProducer.send(data);

            // 4. 响应客户端
            sendResponse(ctx, "HTTP接收成功：" + data.getDeviceId());
        } catch (Exception e) {
            log.error("HTTP数据解析失败：{}", e.getMessage());
            sendResponse(ctx, "解析失败：" + e.getMessage());
        }
    }

    // 发送HTTP响应
    private void sendResponse(ChannelHandlerContext ctx, String message) {
        FullHttpResponse response = new DefaultFullHttpResponse(
                HTTP_1_1, OK,
                ctx.alloc().buffer().writeBytes(message.getBytes(CharsetUtil.UTF_8))
        );
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
        ctx.writeAndFlush(response);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("HTTP连接异常", cause);
        ctx.close();
    }


}
