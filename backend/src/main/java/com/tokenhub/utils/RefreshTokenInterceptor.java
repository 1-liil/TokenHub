package com.tokenhub.utils;
import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.tokenhub.dto.UserDTO;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.lang.Nullable;
import org.springframework.web.servlet.HandlerInterceptor;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class RefreshTokenInterceptor implements HandlerInterceptor{
    private StringRedisTemplate stringRedisTemplate;

    public RefreshTokenInterceptor(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        //0.先清掉本线程上可能残留的身份（T8-5）
        //
        //为什么需要这一行：本拦截器 order=0，是链上第一个。如果上一次请求在这条线程上
        //执行到下面第 6 步 saveUser() 之后、第 7 步 expire() 抛了异常（Redis 超时/连接被拒/
        //主从切换），preHandle 会以异常结束：
        //   - 它自己的 afterCompletion 不会被调用（Spring 只对"已成功返回 true 的前序拦截器"
        //     触发 afterCompletion，而它前面没有任何拦截器）；
        //   - LoginInterceptor 的 afterCompletion 也不会被调用（它压根没执行）。
        //结果 ThreadLocal 里就留着上一个用户的身份。下一个复用这条线程的请求如果没有带 token
        //（下面第 1 步直接 return true），LoginInterceptor 读到"不为 null"就判定已登录 —— 越权。
        //
        //放在最前面而不是包 try/finally，是因为它同时还能兜住"别的代码往 ThreadLocal 里塞了东西"
        //这种情况，而且每请求一次 tl.remove() 的成本可以忽略（它就是一次 ThreadLocalMap.remove）。
        UserHolder.removeUser();

        //1.获取请求头中的token
        String token = request.getHeader("authorization");
        if (StrUtil.isBlank(token)) {
            return true;
        }
        //2.基于token获取redis中的用户
        String key = RedisConstants.LOGIN_USER_KEY + token;
        Map<Object, Object> userMap = stringRedisTemplate.opsForHash().entries(key);
        //3.判断用户是否存在
        if (userMap.isEmpty()) {
            return true;
        }
        //5.将查询到的Hash数据转为UserDTO对象
        UserDTO userDTO = BeanUtil.fillBeanWithMap(userMap, new UserDTO(), false);

        //6.存在，保存用户信息到ThreadLocal
        UserHolder.saveUser(userDTO);

        //7.刷新token有效期
        stringRedisTemplate.expire(key,RedisConstants.LOGIN_USER_TTL, TimeUnit.MINUTES);

        //8.放行
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, @Nullable Exception ex) throws Exception {
        UserHolder.removeUser();
    }
}
