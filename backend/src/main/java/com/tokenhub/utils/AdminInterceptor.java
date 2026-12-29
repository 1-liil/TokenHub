package com.tokenhub.utils;

import com.tokenhub.dto.UserDTO;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.util.HashSet;
import java.util.Set;

@Component
public class AdminInterceptor implements HandlerInterceptor {
    private final Set<Long> admins = new HashSet<>();

    public AdminInterceptor(@Value("${tokenhub.admin-user-ids:}") String configured) {
        for (String value : configured.split(",")) {
            if (!value.trim().isEmpty()) admins.add(Long.valueOf(value.trim()));
        }
    }

    public boolean isAdmin(Long id) { return id != null && admins.contains(id); }

    /**
     * 管理接口专用拦截器：GET/HEAD 同样要求管理员身份。
     * 页面/写接口的拦截器对只读请求放行（历史行为，保持不变），
     * 但管理端列表属于敏感数据，不能仅靠 GET 白名单放行。
     */
    public HandlerInterceptor forApi() {
        return new HandlerInterceptor() {
            @Override
            public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
                return authorize(request, response, false);
            }
        };
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        return authorize(request, response, true);
    }

    private boolean authorize(HttpServletRequest request, HttpServletResponse response, boolean allowRead) {
        if (allowRead && ("GET".equals(request.getMethod()) || "HEAD".equals(request.getMethod()))) return true;
        UserDTO user = UserHolder.getUser();
        if (user == null) { response.setStatus(401); return false; }
        if (!admins.contains(user.getId())) { response.setStatus(403); return false; }
        return true;
    }
}
