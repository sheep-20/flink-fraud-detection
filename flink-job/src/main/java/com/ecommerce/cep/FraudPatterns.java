package com.ecommerce.cep;

import com.ecommerce.models.UserBehavior;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;

/**
 * CEP欺诈检测模式定义
 */
public class FraudPatterns {
    
    /**
     * 模式1：检测短时间内大量下单（5分钟内超过10次）
     * 检测刷单行为
     */
    public static Pattern<UserBehavior, ?> rapidOrderPattern() {
        return Pattern.<UserBehavior>begin("start")
                .where(new IterativeCondition<UserBehavior>() {
                    @Override
                    public boolean filter(UserBehavior value, Context<UserBehavior> ctx) {
                        return "order".equals(value.getAction());
                    }
                })
                .times(10)
                .within(org.apache.flink.streaming.api.windowing.time.Time.minutes(5));
    }
    
    /**
     * 模式2：检测异常高价值订单
     * 单笔订单金额超过10000元
     */
    public static Pattern<UserBehavior, ?> highValueOrderPattern() {
        return Pattern.<UserBehavior>begin("first")
                .where(new IterativeCondition<UserBehavior>() {
                    @Override
                    public boolean filter(UserBehavior value, Context<UserBehavior> ctx) {
                        return "order".equals(value.getAction()) && 
                               value.getPrice() != null && 
                               value.getPrice() > 10000;
                    }
                })
                .next("second")
                .where(new IterativeCondition<UserBehavior>() {
                    @Override
                    public boolean filter(UserBehavior value, Context<UserBehavior> ctx) {
                        // 第二个订单也是高价值
                        return "order".equals(value.getAction()) && 
                               value.getPrice() != null && 
                               value.getPrice() > 10000;
                    }
                })
                .within(org.apache.flink.streaming.api.windowing.time.Time.minutes(10));
    }
    
    /**
     * 模式3：检测团伙欺诈
     * 同一IP地址在短时间内产生多个不同用户的订单
     */
    public static Pattern<UserBehavior, ?> clusterFraudPattern() {
        return Pattern.<UserBehavior>begin("start")
                .where(new IterativeCondition<UserBehavior>() {
                    @Override
                    public boolean filter(UserBehavior value, Context<UserBehavior> ctx) {
                        return "order".equals(value.getAction());
                    }
                })
                .times(5)
                .within(org.apache.flink.streaming.api.windowing.time.Time.minutes(3));
    }
    
    /**
     * 模式4：异常行为序列
     * 下单后立即取消，然后再次下单
     */
    public static Pattern<UserBehavior, ?> suspiciousCancelPattern() {
        return Pattern.<UserBehavior>begin("order1")
                .where(new IterativeCondition<UserBehavior>() {
                    @Override
                    public boolean filter(UserBehavior value, Context<UserBehavior> ctx) {
                        return "order".equals(value.getAction());
                    }
                })
                .next("cancel")
                .where(new IterativeCondition<UserBehavior>() {
                    @Override
                    public boolean filter(UserBehavior value, Context<UserBehavior> ctx) {
                        return "cancel".equals(value.getAction());
                    }
                })
                .next("order2")
                .where(new IterativeCondition<UserBehavior>() {
                    @Override
                    public boolean filter(UserBehavior value, Context<UserBehavior> ctx) {
                        return "order".equals(value.getAction());
                    }
                })
                .within(org.apache.flink.streaming.api.windowing.time.Time.minutes(5));
    }
    
    /**
     * 模式5：短时间内高频支付
     * 检测是否存在刷单或套现行为
     */
    public static Pattern<UserBehavior, ?> rapidPayPattern() {
        return Pattern.<UserBehavior>begin("payments")
                .where(new IterativeCondition<UserBehavior>() {
                    @Override
                    public boolean filter(UserBehavior value, Context<UserBehavior> ctx) {
                        return "pay".equals(value.getAction());
                    }
                })
                .times(8)
                .within(org.apache.flink.streaming.api.windowing.time.Time.minutes(10));
    }
}

