package com.tokenhub.controller;

import com.tokenhub.dto.Result;
import com.tokenhub.service.impl.OrderQueryService;
import com.tokenhub.utils.UserHolder;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/order")
public class OrderController {
    private final OrderQueryService orders;

    public OrderController(OrderQueryService orders) { this.orders = orders; }

    @GetMapping("/list")
    public ResponseEntity<Result> list(@RequestParam(defaultValue = "1") String page,
                                       @RequestParam(defaultValue = "20") String size) {
        Long p = positive(page), s = positive(size);
        if (p == null || s == null || p > 10000 || s > 100) return bad("分页参数无效");
        return ResponseEntity.ok(Result.ok(orders.list(UserHolder.getUser().getId(), p, s)));
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Result> detail(@PathVariable String orderId) {
        Long id = positive(orderId);
        if (id == null) return bad("订单号无效");
        return reply(orders.detail(UserHolder.getUser().getId(), id));
    }

    @GetMapping("/{orderId}/status")
    public ResponseEntity<Result> status(@PathVariable String orderId) {
        Long id = positive(orderId);
        if (id == null) return bad("订单号无效");
        return reply(orders.status(UserHolder.getUser().getId(), id));
    }

    private static Long positive(String text) {
        if (!text.matches("[1-9][0-9]{0,18}")) return null;
        try { return Long.valueOf(text); } catch (NumberFormatException ex) { return null; }
    }

    private static ResponseEntity<Result> bad(String msg) { return ResponseEntity.badRequest().body(Result.fail(msg)); }
    private static ResponseEntity<Result> reply(Object value) {
        return value == null ? ResponseEntity.status(404).body(Result.fail("订单不存在")) : ResponseEntity.ok(Result.ok(value));
    }
}
