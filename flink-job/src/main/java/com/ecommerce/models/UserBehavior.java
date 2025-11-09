package com.ecommerce.models;

import java.time.LocalDateTime;

/**
 * 用户行为事件模型
 */
public class UserBehavior {
    private LocalDateTime timestamp;
    private String userId;
    private String sessionId;
    private String action; // view, add_cart, order, pay, cancel
    private String productId;
    private String productCategory;
    private Double price;
    private String ipAddress;
    private String deviceType;
    private String province;
    private String city;

    // 无参构造
    public UserBehavior() {}

    // 全参构造
    public UserBehavior(LocalDateTime timestamp, String userId, String sessionId,
                       String action, String productId, String productCategory,
                       Double price, String ipAddress, String deviceType,
                       String province, String city) {
        this.timestamp = timestamp;
        this.userId = userId;
        this.sessionId = sessionId;
        this.action = action;
        this.productId = productId;
        this.productCategory = productCategory;
        this.price = price;
        this.ipAddress = ipAddress;
        this.deviceType = deviceType;
        this.province = province;
        this.city = city;
    }

    // Getters and Setters
    public LocalDateTime getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(LocalDateTime timestamp) {
        this.timestamp = timestamp;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public String getAction() {
        return action;
    }

    public void setAction(String action) {
        this.action = action;
    }

    public String getProductId() {
        return productId;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    public String getProductCategory() {
        return productCategory;
    }

    public void setProductCategory(String productCategory) {
        this.productCategory = productCategory;
    }

    public Double getPrice() {
        return price;
    }

    public void setPrice(Double price) {
        this.price = price;
    }

    public String getIpAddress() {
        return ipAddress;
    }

    public void setIpAddress(String ipAddress) {
        this.ipAddress = ipAddress;
    }

    public String getDeviceType() {
        return deviceType;
    }

    public void setDeviceType(String deviceType) {
        this.deviceType = deviceType;
    }

    public String getProvince() {
        return province;
    }

    public void setProvince(String province) {
        this.province = province;
    }

    public String getCity() {
        return city;
    }

    public void setCity(String city) {
        this.city = city;
    }

    @Override
    public String toString() {
        return "UserBehavior{" +
                "timestamp=" + timestamp +
                ", userId='" + userId + '\'' +
                ", action='" + action + '\'' +
                ", productId='" + productId + '\'' +
                ", price=" + price +
                ", ipAddress='" + ipAddress + '\'' +
                '}';
    }
}

