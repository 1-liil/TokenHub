package com.tokenhub.service.impl;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.util.Map;

@Service
public class TokenDecision {
    private final JdbcTemplate db;
    public TokenDecision(JdbcTemplate db) { this.db=db; }

    // Must be called inside either the creation or termination transaction.
    String lock(long id,long user,long activity,long version) {
        db.update("INSERT INTO token_order_decision(order_id,user_id,activity_id,activity_version) VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE order_id=order_id",id,user,activity,version);
        Map<String,Object> row=db.queryForMap("SELECT user_id,activity_id,activity_version,decision FROM token_order_decision WHERE order_id=? FOR UPDATE",id);
        if (TokenCatalogService.num(row,"user_id")!=user || TokenCatalogService.num(row,"activity_id")!=activity || TokenCatalogService.num(row,"activity_version")!=version)
            return "MISMATCH";
        return (String)row.get("decision");
    }
    void created(long id) {
        if (db.update("UPDATE token_order_decision SET decision='CREATED' WHERE order_id=? AND decision='OPEN'",id)!=1)
            throw new IllegalStateException("Lost order creation decision");
    }
    @Transactional(rollbackFor=Exception.class,timeout=15)
    public boolean terminate(long id,long user,long activity,long version,String reason) {
        String prior=lock(id,user,activity,version);
        if ("TERMINATED".equals(prior)) return true;
        if (!"OPEN".equals(prior) || db.queryForObject("SELECT COUNT(*) FROM token_order WHERE id=?",Long.class,id)!=0) return false;
        if (db.update("UPDATE token_order_decision SET decision='TERMINATED',reason=? WHERE order_id=? AND decision='OPEN'",reason,id)!=1)
            throw new IllegalStateException("Lost order termination decision");
        db.update("INSERT INTO token_stock_task(order_id) VALUES(?)",id);
        return true;
    }
}
