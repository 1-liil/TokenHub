package com.tokenhub.controller;

import com.tokenhub.dto.Result;
import com.tokenhub.service.impl.TokenStockAudit;
import com.tokenhub.utils.AdminInterceptor;
import com.tokenhub.utils.UserHolder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name="tokenhub.orders.domain-v06",havingValue="true")
public class TokenStockAuditController {
    private final AdminInterceptor admins;
    private final TokenStockAudit audit;
    public TokenStockAuditController(AdminInterceptor admins,TokenStockAudit audit){this.admins=admins;this.audit=audit;}
    @GetMapping("/admin/stock/{activityId}/reconcile")
    public ResponseEntity<Result> reconcile(@PathVariable long activityId){
        if(!admins.isAdmin(UserHolder.getUser().getId()))return ResponseEntity.status(403).body(Result.fail("需要管理员权限"));
        return ResponseEntity.ok(Result.ok(audit.inspect(activityId)));
    }
    @ExceptionHandler(ResponseStatusException.class) public ResponseEntity<Result> handle(ResponseStatusException e){
        return ResponseEntity.status(e.getStatus()).body(Result.fail(e.getReason()));
    }
}
