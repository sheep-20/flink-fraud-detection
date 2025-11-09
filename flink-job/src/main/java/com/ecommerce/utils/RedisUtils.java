package com.ecommerce.utils;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Redis工具类
 * 用于存储实时处理结果
 */
public class RedisUtils {
    private static JedisPool jedisPool;
    
    static {
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(100);
        config.setMaxIdle(20);
        config.setMinIdle(5);
        config.setTestOnBorrow(true);
        config.setTestOnReturn(true);
        
        jedisPool = new JedisPool(config, "localhost", 6379, 2000);
    }
    
    public static Jedis getJedis() {
        return jedisPool.getResource();
    }
    
    public static void close() {
        if (jedisPool != null) {
            jedisPool.close();
        }
    }
}

