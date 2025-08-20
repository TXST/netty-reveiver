package com.sensor.nettyreceiver.server;

import com.sensor.nettyreceiver.handler.HttpServerHandler;
import com.sensor.nettyreceiver.handler.TcpServerHandler;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import io.netty.handler.codec.LineBasedFrameDecoder;
import io.netty.util.CharsetUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;

@Slf4j
@Component
public class NettyServer {

    @Value("${netty.tcp.port:8081}")
    private int tcpPort;

    @Value("${netty.http.port:8080}")
    private int httpPort;

    // 从Spring容器中注入处理器（关键）
    @Autowired
    private TcpServerHandler tcpServerHandler;

    @Autowired
    private HttpServerHandler httpServerHandler;

    private EventLoopGroup tcpBossGroup;
    private EventLoopGroup tcpWorkerGroup;
    private EventLoopGroup httpBossGroup;
    private EventLoopGroup httpWorkerGroup;

    @PostConstruct
    public void start() throws InterruptedException {
        startTcpServer();
        startHttpServer();
    }

    private void startTcpServer() throws InterruptedException {
        tcpBossGroup = new NioEventLoopGroup(1);
        tcpWorkerGroup = new NioEventLoopGroup();

        ServerBootstrap tcpBootstrap = new ServerBootstrap()
                .group(tcpBossGroup, tcpWorkerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 128)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                .addLast(new LineBasedFrameDecoder(1024))
                                .addLast(new StringDecoder(CharsetUtil.UTF_8))
                                .addLast(new StringEncoder(CharsetUtil.UTF_8))
                                .addLast(tcpServerHandler); // 使用Spring注入的处理器
                    }
                });

        ChannelFuture tcpFuture = tcpBootstrap.bind(tcpPort).sync();
        log.info("TCP服务启动成功，端口：{}", tcpPort);
    }

    private void startHttpServer() throws InterruptedException {
        httpBossGroup = new NioEventLoopGroup(1);
        httpWorkerGroup = new NioEventLoopGroup();

        ServerBootstrap httpBootstrap = new ServerBootstrap()
                .group(httpBossGroup, httpWorkerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 128)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                .addLast(new HttpServerCodec())
                                .addLast(new HttpObjectAggregator(65536))
                                .addLast(httpServerHandler); // 使用Spring注入的处理器
                    }
                });

        ChannelFuture httpFuture = httpBootstrap.bind(httpPort).sync();
        log.info("HTTP服务启动成功，端口：{}", httpPort);
    }

    @PreDestroy
    public void stop() {
        if (tcpBossGroup != null) tcpBossGroup.shutdownGracefully();
        if (tcpWorkerGroup != null) tcpWorkerGroup.shutdownGracefully();
        if (httpBossGroup != null) httpBossGroup.shutdownGracefully();
        if (httpWorkerGroup != null) httpWorkerGroup.shutdownGracefully();
        log.info("Netty服务器已关闭");
    }
}
