package com.ecommerce.functions;

import com.ecommerce.models.UserBehavior;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * 实时指标聚合函数
 * 统计每分钟的PV、UV等指标
 */
public class RealTimeMetricsAggregator extends ProcessFunction<UserBehavior, String> {
    
    private final static DateTimeFormatter minuteFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
    
    // 使用状态保存当前分钟的数据
    private Map<String, Set<String>> pvMap = new HashMap<>();
    private Map<String, Set<String>> uvMap = new HashMap<>();
    private Map<String, Integer> orderCountMap = new HashMap<>();
    private Map<String, Double> revenueMap = new HashMap<>();
    
    @Override
    public void processElement(UserBehavior value, Context ctx, Collector<String> out) throws Exception {
        String minute = value.getTimestamp().format(minuteFormatter);
        
        // 更新指标
        pvMap.putIfAbsent(minute, new HashSet<>());
        uvMap.putIfAbsent(minute, new HashSet<>());
        orderCountMap.putIfAbsent(minute, 0);
        revenueMap.putIfAbsent(minute, 0.0);
        
        // PV统计（所有行为）
        pvMap.get(minute).add(value.getUserId() + value.getSessionId());
        
        // UV统计（唯一用户）
        uvMap.get(minute).add(value.getUserId());
        
        // 订单统计
        if ("order".equals(value.getAction()) || "pay".equals(value.getAction())) {
            orderCountMap.put(minute, orderCountMap.get(minute) + 1);
            if (value.getPrice() != null) {
                revenueMap.put(minute, revenueMap.get(minute) + value.getPrice());
            }
        }
        
        // 输出实时指标
        StringBuilder metrics = new StringBuilder();
        metrics.append("📊 实时指标 [").append(minute).append("]\n");
        metrics.append("  PV: ").append(pvMap.get(minute).size()).append("\n");
        metrics.append("  UV: ").append(uvMap.get(minute).size()).append("\n");
        metrics.append("  订单数: ").append(orderCountMap.get(minute)).append("\n");
        metrics.append("  交易额: ").append(String.format("%.2f", revenueMap.get(minute))).append("元\n");
        
        out.collect(metrics.toString());
    }
}

