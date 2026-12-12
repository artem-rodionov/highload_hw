package ru.itmo.ratelimiter;

import java.time.Duration;
import redis.clients.jedis.ConnectionPool;
import redis.clients.jedis.ConnectionPoolConfig;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.providers.PooledConnectionProvider;

public class RateLimiter {
    private final ConnectionPoolConfig poolConfig = new ConnectionPoolConfig();
    private final RedisClient client;
    private final long MAX_LIMIT;
    private final long EXPIRE;
//    public static final String KEY = "COUNT";

    public RateLimiter(String host, String port, long limit, long secondsToExpire) {
        poolConfig.setMaxTotal(8);
        client = RedisClient.builder()
                .poolConfig(poolConfig)
                .hostAndPort(HostAndPort.from(host + ":" + port))
                .build();
        MAX_LIMIT = limit;
        EXPIRE = secondsToExpire;
    }

    public boolean requestIsLimited(String key) {
            long current = client.incr(key);
            if (current == 1) {
                client.expire(key, EXPIRE);
            }
            return current > MAX_LIMIT;
    }

    public void clean() {
        client.flushDB();
    }
}
