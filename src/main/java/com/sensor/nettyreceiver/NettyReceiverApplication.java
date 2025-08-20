package com.sensor.nettyreceiver;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class NettyReceiverApplication {
    public static void main(String[] args) {
        SpringApplication.run(NettyReceiverApplication.class, args);
    }
}

