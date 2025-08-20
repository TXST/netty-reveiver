package com.sensor.nettyreceiver.model;

import lombok.Data;

/**
 * 传感器数据模型（通用格式，可扩展）
 */
@Data
public class SensorData {
    // 设备唯一标识
    private String deviceId;
    // 设备类型（如temperature、humidity）
    private String deviceType;
    // 采集值（动态字段，这里简化为Double，实际可扩展为Map）
    private Double value;
    // 采集时间戳（毫秒）
    private Long timestamp;
}

