package com.ecommerce.functions;

import com.ecommerce.models.FraudAlert;
import com.ecommerce.models.UserBehavior;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 欺诈告警生成函数
 * 将CEP匹配的结果转换为告警
 */
public class FraudAlertFunction implements FlatMapFunction<List<UserBehavior>, FraudAlert> {
    
    private String alertType;
    private Integer riskLevel;

    public FraudAlertFunction(String alertType, Integer riskLevel) {
        this.alertType = alertType;
        this.riskLevel = riskLevel;
    }

    @Override
    public void flatMap(List<UserBehavior> events, Collector<FraudAlert> out) throws Exception {
        if (events == null || events.isEmpty()) {
            return;
        }

        UserBehavior firstEvent = events.get(0);
        
        double totalAmount = events.stream()
            .filter(e -> e.getPrice() != null)
            .mapToDouble(UserBehavior::getPrice)
            .sum();
        
        String description = generateDescription(alertType, events, totalAmount);
        
        FraudAlert alert = new FraudAlert();
        alert.setAlertTime(LocalDateTime.now());
        alert.setAlertType(alertType);
        alert.setUserId(firstEvent.getUserId());
        alert.setDescription(description);
        alert.setTotalAmount(totalAmount);
        alert.setEventCount(events.size());
        alert.setIpAddress(firstEvent.getIpAddress());
        alert.setEvents(events);
        alert.setRiskLevel(riskLevel);
        
        out.collect(alert);
    }

    private String generateDescription(String alertType, List<UserBehavior> events, double totalAmount) {
        switch (alertType) {
            case "RAPID_ORDERS":
                return String.format("用户在5分钟内下单%d次，涉及金额%.2f元，存在刷单风险",
                    events.size(), totalAmount);
            case "HIGH_VALUE":
                return String.format("用户单笔订单金额异常：%.2f元，超过平均订单金额5倍",
                    totalAmount);
            case "CLUSTER_FRAUD":
                String ip = events.get(0).getIpAddress();
                long uniqueUsers = events.stream().map(UserBehavior::getUserId).distinct().count();
                return String.format("检测到IP地址 %s 短时间内产生%d个不同用户订单，存在团伙欺诈嫌疑",
                    ip, uniqueUsers);
            default:
                return String.format("检测到异常行为：%s，涉及%d个事件", alertType, events.size());
        }
    }
}

