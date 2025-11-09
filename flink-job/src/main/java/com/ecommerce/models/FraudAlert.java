package com.ecommerce.models;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 欺诈告警模型
 */
public class FraudAlert {
    private LocalDateTime alertTime;
    private String alertType; // RAPID_ORDERS, HIGH_VALUE, CLUSTER_FRAUD
    private String userId;
    private String description;
    private Double totalAmount;
    private Integer eventCount;
    private String ipAddress;
    private List<UserBehavior> events;
    private Integer riskLevel; // 1-5, 5最高风险

    public FraudAlert() {}

    public FraudAlert(LocalDateTime alertTime, String alertType, String userId,
                     String description, Double totalAmount, Integer eventCount,
                     String ipAddress, List<UserBehavior> events, Integer riskLevel) {
        this.alertTime = alertTime;
        this.alertType = alertType;
        this.userId = userId;
        this.description = description;
        this.totalAmount = totalAmount;
        this.eventCount = eventCount;
        this.ipAddress = ipAddress;
        this.events = events;
        this.riskLevel = riskLevel;
    }

    // Getters and Setters
    public LocalDateTime getAlertTime() { return alertTime; }
    public void setAlertTime(LocalDateTime alertTime) { this.alertTime = alertTime; }
    
    public String getAlertType() { return alertType; }
    public void setAlertType(String alertType) { this.alertType = alertType; }
    
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    
    public Double getTotalAmount() { return totalAmount; }
    public void setTotalAmount(Double totalAmount) { this.totalAmount = totalAmount; }
    
    public Integer getEventCount() { return eventCount; }
    public void setEventCount(Integer eventCount) { this.eventCount = eventCount; }
    
    public String getIpAddress() { return ipAddress; }
    public void setIpAddress(String ipAddress) { this.ipAddress = ipAddress; }
    
    public List<UserBehavior> getEvents() { return events; }
    public void setEvents(List<UserBehavior> events) { this.events = events; }
    
    public Integer getRiskLevel() { return riskLevel; }
    public void setRiskLevel(Integer riskLevel) { this.riskLevel = riskLevel; }

    @Override
    public String toString() {
        return "FraudAlert{" +
                "alertTime=" + alertTime +
                ", alertType='" + alertType + '\'' +
                ", userId='" + userId + '\'' +
                ", description='" + description + '\'' +
                ", totalAmount=" + totalAmount +
                ", eventCount=" + eventCount +
                ", riskLevel=" + riskLevel +
                '}';
    }
}

