package com.tokenhub.controller;

import com.tokenhub.dto.Result;
import com.tokenhub.service.impl.TokenCatalogService;
import com.tokenhub.service.impl.TokenTradeService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name="tokenhub.orders.domain-v05", havingValue="true")
public class TokenCatalogController {
    private final TokenCatalogService catalog;
    private final TokenTradeService trades;
    public TokenCatalogController(TokenCatalogService catalog, TokenTradeService trades) { this.catalog=catalog; this.trades=trades; }
    @GetMapping("/providers")
    public Result providers()
    { return Result.ok(catalog.providers()); }
    @GetMapping("/models")
    public Result models(@RequestParam(defaultValue="") String query,
            @RequestParam(required=false) Long providerId, @RequestParam(defaultValue="1") int page,
            @RequestParam(defaultValue="20") int size) { return Result.ok(catalog.models(query,providerId,page,size)); }
    @GetMapping("/models/{id}") public Result model(@PathVariable long id) { return Result.ok(catalog.model(id)); }
    @GetMapping("/packages") public Result packages(@RequestParam long modelId) { return Result.ok(catalog.packages(modelId)); }
    @GetMapping("/packages/{id}") public Result pack(@PathVariable long id) { return Result.ok(catalog.pack(id)); }
    @GetMapping("/activities") public Result activities(@RequestParam(required=false) Long modelId) { return Result.ok(catalog.activities(modelId)); }
    @GetMapping("/activities/{id}") public Result activity(@PathVariable long id) { return Result.ok(catalog.activity(id)); }
    @PostMapping("/activities") public Result create(@RequestBody TokenCatalogService.ActivityDraft body) { return Result.ok(catalog.create(body)); }
    @PostMapping("/activities/{id}/publish") public Result publish(@PathVariable long id) { return catalog.publish(id); }
    /** 下架：只改数据库状态，不触碰 Redis 库存 */
    @PostMapping("/activities/{id}/offline") public Result offline(@PathVariable long id) { return catalog.offline(id); }
    /** 管理端活动列表：含草稿/已发布/已下架，仅管理员可访问（GET 同样校验） */
    @GetMapping("/admin/activities") public Result adminActivities() { return Result.ok(catalog.adminActivities()); }
    /** 前端据此决定是否显示“活动管理”入口；非管理员被拦截器挡在 403，不泄露数据 */
    @GetMapping("/admin/session")
    public Result adminSession() {
        return Result.ok(java.util.Collections.singletonMap("isAdmin", Boolean.TRUE));
    }
    @PostMapping("/activities/{id}/seckill") public Result reserve(@PathVariable long id) { return trades.reserve(id); }
    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<Result> status(ResponseStatusException e) { return ResponseEntity.status(e.getStatus()).body(Result.fail(e.getReason())); }
}
