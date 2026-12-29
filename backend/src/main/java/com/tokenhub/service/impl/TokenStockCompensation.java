package com.tokenhub.service.impl;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.util.*;
import static com.tokenhub.utils.RedisConstants.*;
import static com.tokenhub.service.impl.TokenCatalogService.num;

@Service
public class TokenStockCompensation {
    private static final DefaultRedisScript<Long> RELEASE=new DefaultRedisScript<>();
    static { RELEASE.setLocation(new ClassPathResource("release-token-stock.lua")); RELEASE.setResultType(Long.class); }
    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    public TokenStockCompensation(JdbcTemplate db,StringRedisTemplate redis){this.db=db;this.redis=redis;}
    List<Long> due(){return db.queryForList("SELECT order_id FROM token_stock_task WHERE state IN ('READY','RETRY') AND next_attempt<=NOW() ORDER BY next_attempt,order_id LIMIT 20",Long.class);}

    @Transactional(rollbackFor=Exception.class,timeout=15)
    public void execute(long id){
        // task_type is joined in so one method can serve both compensation classes.
        // o.status is the order's lifecycle state; rows without an order return null.
        List<Map<String,Object>> rows=db.queryForList("SELECT t.attempts,t.task_type,d.user_id,d.activity_id,d.activity_version,d.decision,a.initial_stock,a.version,o.status AS order_status FROM token_stock_task t JOIN token_order_decision d ON d.order_id=t.order_id LEFT JOIN seckill_activity a ON a.id=d.activity_id LEFT JOIN token_order o ON o.id=t.order_id WHERE t.order_id=? AND t.state IN ('READY','RETRY') AND t.next_attempt<=NOW() FOR UPDATE",id);
        if(rows.isEmpty())return;
        Map<String,Object> r=rows.get(0); long activity=num(r,"activity_id"), version=num(r,"activity_version"), user=num(r,"user_id");
        String mode;
        if("ORDER_CLOSE_RELEASE".equals(r.get("task_type"))){
            // B class: an order existed and was closed by timeout. Preconditions are
            // the mirror image of A class — the order MUST exist and MUST be closed —
            // so this cannot share the A-class condition below.
            if(!"CLOSED".equals(r.get("order_status"))){review(id,"CLOSE_STATE_MISMATCH");return;}
            if(!"CREATED".equals(r.get("decision")) || r.get("version")==null || num(r,"version")!=version){review(id,"DECISION_OR_ACTIVITY_MISMATCH");return;}
            // Keep the buyer flag: uq_user_activity still has a row for this user, so
            // re-opening the Lua "one per person" gate would only create a doomed retry.
            mode="KEEP_BUYER";
        }else{
            // A class: unchanged, including the "no order must exist" guard. Do not
            // delete that guard just because B class does not need it.
            if(!"TERMINATED".equals(r.get("decision")) || r.get("version")==null || num(r,"version")!=version
                    || db.queryForObject("SELECT COUNT(*) FROM token_order WHERE id=?",Long.class,id)!=0){review(id,"DECISION_OR_ACTIVITY_MISMATCH");return;}
            mode="FULL";
        }
        Long ret;
        try {
            ret=redis.execute(RELEASE,Arrays.asList(tokenStockKey(activity),tokenActivityKey(activity),tokenBuyersKey(activity),ownersKey(activity),reservationsKey(activity),tokenReceiptKey(Long.toString(id))),
                    Long.toString(user),Long.toString(id),Long.toString(activity),Long.toString(version),r.get("initial_stock").toString(),mode);
        } catch(org.springframework.dao.DataAccessException e){
            int retries=(int)num(r,"attempts")+1;
            if(retries>=12)review(id,"REDIS_RETRY_EXHAUSTED");
            else db.update("UPDATE token_stock_task SET state='RETRY', attempts=attempts+1,next_attempt=TIMESTAMPADD(SECOND,?,NOW()),last_error='REDIS_UNAVAILABLE' WHERE order_id=?",Math.min(300,1<<Math.min(8,retries)),id);
            return;
        }
        if(Long.valueOf(1).equals(ret)||Long.valueOf(2).equals(ret))
            db.update("UPDATE token_stock_task SET state='DONE',attempts=attempts+1,last_error=NULL WHERE order_id=?",id);
        else review(id,"RESERVATION_OWNERSHIP_OR_STOCK_MISMATCH");
    }
    private void review(long id,String reason){db.update("UPDATE token_stock_task SET state='REVIEW',attempts=attempts+1,last_error=? WHERE order_id=?",reason,id);}
}
