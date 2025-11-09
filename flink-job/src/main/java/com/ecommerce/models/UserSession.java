package com.ecommerce.models;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

/**
 * 用户会话聚合结果
 */
public class UserSession {
    private String userId;
    private String sessionId;
    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private Long durationSeconds;
    private List<String> actions;
    private List<String> products;
    private Double totalAmount;
    private Integer viewCount;
    private Integer orderCount;
    private Integer payCount;

    public UserSession() {
        this.actions = new ArrayList<>();
        this.products = new ArrayList<>();
    }

    public UserSession(String userId, String sessionId) {
        this();
        this.userId = userId;
        this.sessionId = sessionId;
    }

    // Getters and Setters
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    
    public String getSessionId() { return sessionId; }
    public void setSessionId(String sessionId) { this.sessionId = sessionId; }
    
    public LocalDateTime getStartTime() { return startTime; }
    public void setStartTime(LocalDateTime startTime) { this.startTime = startTime; }
    
    public LocalDateTime getEndTime() { return endTime; }
    public void setEndTime(LocalDateTime endTime) { this.endTime = endTime; }
    
    public Long getDurationSeconds() { return durationSeconds; }
    public void setDurationSeconds(Long durationSeconds) { this.durationSeconds = durationSeconds; }
    
    public List<String> getActions() { return actions; }
    public void setActions(List<String> actions) { this.actions = actions; }
    
    public List<String> getProducts() { return products; }
    public void setProducts(List<String> products) { this.products = products; }
    
    public Double getTotalAmount() { return totalAmount; }
    public void setTotalAmount(Double totalAmount) { this.totalAmount = totalAmount; }
    
    public Integer getViewCount() { return viewCount; }
    public void setViewCount(Integer viewCount) { this.viewCount = viewCount; }
    
    public Integer getOrderCount() { return orderCount; }
    public void setOrderCount(Integer orderCount) { this.orderCount = orderCount; }
    
    public Integer getPayCount() { return payCount; }
    public void setPayCount(Integer payCount) { this.payCount = payCount; }

    @Override
    public String toString() {
        return "UserSession{" +
                "userId='" + userId + '\'' +
                ", sessionId='" + sessionId + '\'' +
                ", durationSeconds=" + durationSeconds +
                ", totalAmount=" + totalAmount +
                ", viewCount=" + viewCount +
                ", orderCount=" + orderCount +
                ", payCount=" + payCount +
                '}';
    }
}

