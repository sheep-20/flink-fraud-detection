package com.ecommerce.functions;

import com.ecommerce.models.UserBehavior;
import com.ecommerce.models.UserSession;
import org.apache.flink.api.common.functions.AggregateFunction;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 会话窗口聚合函数
 * 统计用户在一个会话内的行为
 */
public class SessionWindowAggregator implements AggregateFunction<UserBehavior, SessionWindowAggregator.Accumulator, UserSession> {

    public static class Accumulator {
        String userId;
        String sessionId;
        LocalDateTime startTime;
        LocalDateTime endTime;
        List<String> actions = new ArrayList<>();
        Set<String> products = new HashSet<>();
        Double totalAmount = 0.0;
        Integer viewCount = 0;
        Integer orderCount = 0;
        Integer payCount = 0;
    }

    @Override
    public Accumulator createAccumulator() {
        return new Accumulator();
    }

    @Override
    public Accumulator add(UserBehavior value, Accumulator acc) {
        if (acc.userId == null) {
            acc.userId = value.getUserId();
            acc.sessionId = value.getSessionId();
            acc.startTime = value.getTimestamp();
        }
        acc.endTime = value.getTimestamp();
        acc.actions.add(value.getAction());
        acc.products.add(value.getProductId());
        
        // 统计各类型行为
        if ("view".equals(value.getAction())) {
            acc.viewCount++;
        } else if ("order".equals(value.getAction())) {
            acc.orderCount++;
            acc.totalAmount += value.getPrice() != null ? value.getPrice() : 0;
        } else if ("pay".equals(value.getAction())) {
            acc.payCount++;
        }
        
        return acc;
    }

    @Override
    public UserSession getResult(Accumulator acc) {
        UserSession session = new UserSession();
        session.setUserId(acc.userId);
        session.setSessionId(acc.sessionId);
        session.setStartTime(acc.startTime);
        session.setEndTime(acc.endTime);
        session.setDurationSeconds(acc.endTime != null && acc.startTime != null
            ? Duration.between(acc.startTime, acc.endTime).getSeconds() : 0L);
        session.setActions(new ArrayList<>(acc.actions));
        session.setProducts(new ArrayList<>(acc.products));
        session.setTotalAmount(acc.totalAmount);
        session.setViewCount(acc.viewCount);
        session.setOrderCount(acc.orderCount);
        session.setPayCount(acc.payCount);
        return session;
    }

    @Override
    public Accumulator merge(Accumulator acc1, Accumulator acc2) {
        acc1.endTime = acc2.endTime;
        acc1.actions.addAll(acc2.actions);
        acc1.products.addAll(acc2.products);
        acc1.totalAmount += acc2.totalAmount;
        acc1.viewCount += acc2.viewCount;
        acc1.orderCount += acc2.orderCount;
        acc1.payCount += acc2.payCount;
        return acc1;
    }
}

