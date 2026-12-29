package com.tokenhub.service.impl;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.util.List;
import java.util.Map;
import static com.tokenhub.service.impl.VoucherOrderTransactionService.Outcome;
import static com.tokenhub.service.impl.TokenCatalogService.num;

@Service
public class TokenOrderTransactionService {
    private final JdbcTemplate db;
    private final TokenDecision decisions;
    public TokenOrderTransactionService(JdbcTemplate db, TokenDecision decisions) { this.db=db; this.decisions=decisions; }

    @Transactional(timeout=15, rollbackFor=Exception.class)
    public Outcome create(long id,long user,long activity,long version,boolean v06) {
        String prior=v06 ? decisions.lock(id,user,activity,version) : "OPEN";
        if ("MISMATCH".equals(prior)) return Outcome.ORDER_ID_CONFLICT;
        if ("TERMINATED".equals(prior)) return Outcome.TERMINATED;
        List<Map<String,Object>> existing=db.queryForList("select user_id,activity_id,activity_version from token_order where id=?",id);
        if (!existing.isEmpty()) {
            Map<String,Object> row=existing.get(0);
            return num(row,"user_id")==user && num(row,"activity_id")==activity && num(row,"activity_version")==version
                    ? Outcome.ALREADY_COMMITTED : Outcome.ORDER_ID_CONFLICT;
        }
        if (db.queryForObject("select count(*) from token_order where user_id=? and activity_id=?",Long.class,user,activity)>0)
            return Outcome.ALREADY_PURCHASED;
        int changed=db.update("update seckill_activity set stock=stock-1 where id=? and version=? and status in ('PUBLISHED','CLOSED') and stock>0",activity,version);
        if (changed==0) return Outcome.STOCK_UNAVAILABLE;
        if (changed!=1 || db.update("insert into token_order(id,user_id,activity_id,package_id,package_name,amount_cents,token_count,model_key,provider_code,activity_title,activity_version"+(v06?",model_id":"")+") "
                + "select ?,?,id,package_id,snapshot_package_name,price_cents,snapshot_token_count,snapshot_model_key,snapshot_provider_code,title,version"
                +(v06?",snapshot_model_id":"")+" from seckill_activity where id=? and version=?",id,user,activity,version)!=1) throw new IllegalStateException("Unexpected token order write result");
        if(v06) decisions.created(id);
        return Outcome.CREATED;
    }
}
