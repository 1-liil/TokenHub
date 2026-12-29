package com.tokenhub.controller;

import com.tokenhub.dto.Result;
import com.tokenhub.utils.UserHolder;
import com.tokenhub.service.impl.TokenSettlement;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import java.util.*;

@RestController
@Profile({"v06-test","v06-dev","k8s"})
@ConditionalOnProperty(name="tokenhub.orders.mock-settlement",havingValue="true")
public class TokenAccountController {
    private final JdbcTemplate db;
    private final TokenSettlement settlement;
    public TokenAccountController(JdbcTemplate db,TokenSettlement settlement) { this.db=db; this.settlement=settlement; }

    @PostMapping("/order/{id}/mock-pay") public Result pay(@PathVariable long id) {
        return Result.ok(settlement.pay(user(),id));
    }
    @GetMapping("/account/list") public Result accounts() {
        return Result.ok(db.queryForList("SELECT CAST(a.model_id AS CHAR) AS modelId,m.name AS modelName,m.model_key AS modelKey,CAST(a.balance AS CHAR) AS balance,CAST(a.frozen AS CHAR) AS frozen FROM token_account a JOIN model_service m ON m.id=a.model_id WHERE a.user_id=? ORDER BY a.model_id",user()));
    }
    @GetMapping("/account/transactions") public ResponseEntity<Result> transactions(@RequestParam(required=false) Long modelId,
            @RequestParam(defaultValue="1") int page,@RequestParam(defaultValue="20") int size) {
        if(page<1 || page>10000 || size<1 || size>100 || (modelId!=null && modelId<1)) return ResponseEntity.badRequest().body(Result.fail("分页参数无效"));
        String predicate=" WHERE user_id=?"+(modelId==null?"":" AND model_id=?");
        List<Object> args=new ArrayList<>(); args.add(user()); if(modelId!=null)args.add(modelId);
        Long total=db.queryForObject("SELECT COUNT(*) FROM token_transaction"+predicate,Long.class,args.toArray());
        args.add(size); args.add((page-1)*size);
        Map<String,Object> data=new LinkedHashMap<>();
        data.put("items",db.queryForList("SELECT CAST(id AS CHAR) AS id,CAST(model_id AS CHAR) AS modelId,business_type AS businessType,CAST(business_id AS CHAR) AS orderId,CAST(delta AS CHAR) AS delta,CAST(before_balance AS CHAR) AS beforeBalance,CAST(after_balance AS CHAR) AS afterBalance,created_at AS createdAt FROM token_transaction"+predicate+" ORDER BY id DESC LIMIT ? OFFSET ?",args.toArray()));
        data.put("total",total); return ResponseEntity.ok(Result.ok(data));
    }
    @ExceptionHandler(ResponseStatusException.class) public ResponseEntity<Result> status(ResponseStatusException e) {
        return ResponseEntity.status(e.getStatus()).body(Result.fail(e.getReason()));
    }
    private static long user(){return UserHolder.getUser().getId();}
}
