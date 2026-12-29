package com.tokenhub.utils;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/**
 * 缓存重建繁忙：拿不到重建锁，且降级通道也已饱和或超时。
 *
 * <p>为什么是 503 而不是 500：这是一个"现在不行、稍后可以"的状态，不是程序坏了。
 * 503 让调用方和监控都能区分"重试有用"和"重试没用"。
 *
 * <p>为什么继承 {@link ResponseStatusException}：{@code TokenCatalogController} 已经有
 * 一个针对它的 {@code @ExceptionHandler}，会把这个异常翻译成带原因的状态码；
 * 如果继承 RuntimeException，会被 {@code WebExceptionAdvice} 吞成
 * "服务器异常" + HTTP 200，调用方看不出发生了什么——那正是修复前的问题。
 */
public class CacheRebuildBusyException extends ResponseStatusException {

    public CacheRebuildBusyException(String key, String reason) {
        super(HttpStatus.SERVICE_UNAVAILABLE, "缓存重建繁忙(" + reason + "): " + key);
    }
}
