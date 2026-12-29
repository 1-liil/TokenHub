package com.tokenhub.config;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.config.SingleServerConfig;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.util.StringUtils;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RedissionConfig {
    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient(RedisProperties properties) {
        // This application uses a standalone Redis instance; bind both clients to the same settings.
        if (StringUtils.hasText(properties.getUrl()) || properties.getCluster() != null
                || properties.getSentinel() != null) {
            throw new IllegalArgumentException("Configure a standalone Redis host, port and database for both clients");
        }
        Config config = new Config();
        String scheme = properties.isSsl() ? "rediss://" : "redis://";
        SingleServerConfig server = config.useSingleServer()
                .setAddress(scheme + properties.getHost() + ":" + properties.getPort())
                .setDatabase(properties.getDatabase());
        if (StringUtils.hasText(properties.getPassword())) server.setPassword(properties.getPassword());
        return Redisson.create(config);
    }
}
