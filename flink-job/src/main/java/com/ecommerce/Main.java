package com.ecommerce;

import com.ecommerce.cep.FraudPatterns;
import com.ecommerce.functions.*;
import com.ecommerce.models.FraudAlert;
import com.ecommerce.models.UserBehavior;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternStream;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import java.util.Map;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * 实时电商用户行为分析与欺诈检测系统
 * 
 * 核心功能：
 * 1. 从Kafka读取用户行为数据流
 * 2. CEP实时检测欺诈模式
 * 3. 会话窗口聚合用户行为
 * 4. 实时指标统计
 * 5. 结果写入Redis和文件
 */
public class Main {
    
    private static final String KAFKA_BOOTSTRAP = "kafka:9092";
    private static final String INPUT_TOPIC = "user-behavior";
    private static final String GROUP_ID = "flink-fraud-detection";
    
    public static void main(String[] args) throws Exception {
        // 1. 创建执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 2. 配置检查点和容错
        setupCheckpointing(env);
        
        // 3. 从Kafka读取数据流（已包含水位线设置）
        DataStream<UserBehavior> behaviorStreamWithWatermark = createKafkaSource(env)
                .filter(behavior -> behavior != null)  // 过滤掉反序列化失败的记录
                .name("filter-null");
        
        // 5. 实时指标统计
        printMetrics(behaviorStreamWithWatermark);
        
        // 6. CEP欺诈检测
        detectFraudPatterns(behaviorStreamWithWatermark);
        
        // 7. 会话分析
        analyzeSessions(behaviorStreamWithWatermark);
        
        // 8. 执行作业
        env.execute("Real-time E-commerce Fraud Detection System");
    }
    
    /**
     * 配置检查点机制
     */
    private static void setupCheckpointing(StreamExecutionEnvironment env) {
        // 启用检查点，精确一次语义
        env.enableCheckpointing(60000); // 每60秒
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500);
        env.getCheckpointConfig().setCheckpointTimeout(600000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
    }
    
    /**
     * 创建Kafka数据源
     * 使用新的Kafka连接器API
     */
    private static DataStream<UserBehavior> createKafkaSource(StreamExecutionEnvironment env) {
        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", KAFKA_BOOTSTRAP);
        // 使用唯一的消费组，确保从 earliest 拉取并避免旧位点干扰
        kafkaProps.setProperty("group.id", GROUP_ID);
        kafkaProps.setProperty("auto.offset.reset", "earliest");
        
        return env.fromSource(
            org.apache.flink.connector.kafka.source.KafkaSource.<UserBehavior>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP)
                .setTopics(INPUT_TOPIC)
                .setGroupId(GROUP_ID)
                .setStartingOffsets(org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new UserBehaviorDeserializer())
                .build(),
            WatermarkStrategy.<UserBehavior>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, timestamp) -> 
                    event.getTimestamp().toEpochSecond(java.time.ZoneOffset.of("+8")) * 1000),
            "kafka-source"
        );
    }
    
    /**
     * 实时指标统计
     */
    private static void printMetrics(DataStream<UserBehavior> stream) {
        stream
                .process(new RealTimeMetricsAggregator())
                .print("Metrics");
    }
    
    /**
     * CEP欺诈检测
     */
    private static void detectFraudPatterns(DataStream<UserBehavior> stream) {
        // 模式1：短时间内大量下单
        PatternStream<UserBehavior> rapidOrderPattern = CEP.pattern(
                stream.keyBy(UserBehavior::getUserId),
                FraudPatterns.rapidOrderPattern()
        );
        
        DataStream<FraudAlert> rapidAlerts = rapidOrderPattern.flatSelect(
                (Map<String, List<UserBehavior>> pattern, Collector<FraudAlert> out) -> {
                    List<UserBehavior> events = pattern.get("start");
                    if (events != null && !events.isEmpty()) {
                        new FraudAlertFunction("RAPID_ORDERS", 5).flatMap(events, out);
                    }
                }, 
                TypeInformation.of(FraudAlert.class)
        );
        
        rapidAlerts.print("Rapid Order Alerts");
        
        // 模式2：异常高价值订单
        PatternStream<UserBehavior> highValuePattern = CEP.pattern(
                stream.keyBy(UserBehavior::getUserId),
                FraudPatterns.highValueOrderPattern()
        );
        
        DataStream<FraudAlert> highValueAlerts = highValuePattern.flatSelect(
                (Map<String, List<UserBehavior>> pattern, Collector<FraudAlert> out) -> {
                    List<UserBehavior> events = pattern.get("first");
                    if (events != null && !events.isEmpty()) {
                        new FraudAlertFunction("HIGH_VALUE", 4).flatMap(events, out);
                    }
                },
                TypeInformation.of(FraudAlert.class)
        );
        
        highValueAlerts.print("High Value Alerts");
        
        // 模式3：团伙欺诈
        PatternStream<UserBehavior> clusterFraudPattern = CEP.pattern(
                stream.keyBy(UserBehavior::getIpAddress),
                FraudPatterns.clusterFraudPattern()
        );
        
        DataStream<FraudAlert> clusterAlerts = clusterFraudPattern.flatSelect(
                (Map<String, List<UserBehavior>> pattern, Collector<FraudAlert> out) -> {
                    List<UserBehavior> events = pattern.get("start");
                    if (events != null && !events.isEmpty()) {
                        new FraudAlertFunction("CLUSTER_FRAUD", 5).flatMap(events, out);
                    }
                },
                TypeInformation.of(FraudAlert.class)
        );
        
        clusterAlerts.print("Cluster Fraud Alerts");
    }
    
    /**
     * 会话分析
     */
    private static void analyzeSessions(DataStream<UserBehavior> stream) {
        stream
                .keyBy(UserBehavior::getUserId)
                .window(EventTimeSessionWindows.withGap(Time.minutes(5)))
                .aggregate(new SessionWindowAggregator())
                .print("Session Analysis");
    }
}

