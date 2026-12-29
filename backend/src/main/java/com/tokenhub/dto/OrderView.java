package com.tokenhub.dto;

import lombok.Data;
import java.time.LocalDateTime;

@Data
public class OrderView {
    private String orderId;
    private String packageName;
    private Long amountCents;
    private LocalDateTime createTime;
    private String orderStatus;
    @com.fasterxml.jackson.databind.annotation.JsonSerialize(using=com.fasterxml.jackson.databind.ser.std.ToStringSerializer.class)
    private Long tokenCount;
    private String modelKey;
    private String providerCode;
    private String activityTitle;
    @com.fasterxml.jackson.databind.annotation.JsonSerialize(using=com.fasterxml.jackson.databind.ser.std.ToStringSerializer.class)
    private Long activityId;
    private Integer activityVersion;
    private String orderSource;
    private Boolean mockPayEligible;
    private LocalDateTime settledAt;
    private String modelId;
}
