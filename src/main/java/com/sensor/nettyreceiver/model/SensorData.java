package com.sensor.nettyreceiver.model;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.Data;

/**
 * 传感器数据模型
 */
@Data
public class SensorData {

//    private String mineId;
    // 设备唯一标识
    private String deviceId;
    // 设备类型（如temperature、humidity）
//    private String deviceType;
    // 采集时间戳（毫秒）
    private Long timestamp;
    //数据体
    private JsonNode dataJson;
}

