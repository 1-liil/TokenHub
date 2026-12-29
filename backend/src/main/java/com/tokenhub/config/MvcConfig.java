package com.tokenhub.config;

import com.tokenhub.utils.LoginInterceptor;
import com.tokenhub.utils.RefreshTokenInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import javax.annotation.Resource;

@Configuration
public class MvcConfig implements WebMvcConfigurer {
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private com.tokenhub.utils.AdminInterceptor adminInterceptor;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        //登录拦截器
        registry.addInterceptor(new LoginInterceptor())
                .excludePathPatterns(
                        "/blog/hot",
                        "/shop/**",
                        "/voucher/**",
                        "/shop-type/**",
                        "/providers", "/models", "/models/**", "/packages", "/packages/**", "/activities", "/activities/**",
                        "/user/code",
                        "/user/login",
                        // Actuator (T3 / K8s): health probes (/actuator/health, /liveness, /readiness)
                        // and /actuator/info must answer without a token, otherwise K8s kubelet probes
                        // or monitoring scripts get 401 instead of health state.
                        "/actuator/health", "/actuator/health/**", "/actuator/info"
                ).order(1);
        registry.addInterceptor(adminInterceptor)
                .addPathPatterns("/shop", "/shop/**", "/voucher", "/voucher/**", "/shop-type/**").order(2);
        registry.addInterceptor(adminInterceptor).addPathPatterns("/activities", "/activities/**")
                .excludePathPatterns("/activities/*/seckill").order(2);
        //管理端数据接口：GET 同样要求管理员，不能复用上面“GET 放行”的规则
        registry.addInterceptor(adminInterceptor.forApi()).addPathPatterns("/admin", "/admin/**").order(2);
        registry.addInterceptor(new LoginInterceptor()).addPathPatterns("/activities/*/seckill").order(1);
        //token刷新的拦截器
        registry.addInterceptor(new RefreshTokenInterceptor(stringRedisTemplate)).addPathPatterns("/**").order(0);

    }
}
