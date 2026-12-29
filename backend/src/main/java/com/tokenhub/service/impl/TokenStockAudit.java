package com.tokenhub.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import java.util.*;
import static com.tokenhub.utils.RedisConstants.*;
import static com.tokenhub.service.impl.TokenCatalogService.num;

@Slf4j
@Service
public class TokenStockAudit {
    private static final int LIMIT=10000;
    private final JdbcTemplate db;
    private final StringRedisTemplate redis;
    private final long payTimeoutSeconds;
    public TokenStockAudit(JdbcTemplate db,StringRedisTemplate redis,
                          @org.springframework.beans.factory.annotation.Value("${tokenhub.orders.pay-timeout-seconds:900}") long payTimeoutSeconds){
        this.db=db;this.redis=redis;this.payTimeoutSeconds=payTimeoutSeconds;
    }

    @Transactional(readOnly=true,timeout=10)
    public Map<String,Object> inspect(long activity){
        List<Map<String,Object>> activities=db.queryForList("SELECT initial_stock,stock,version FROM seckill_activity WHERE id=?",activity);
        if(activities.isEmpty())throw new ResponseStatusException(HttpStatus.NOT_FOUND,"活动不存在");
        Map<String,Object> a=activities.get(0);
        Long indexed=redis.opsForHash().size(reservationsKey(activity));
        if(indexed==null || indexed>LIMIT) throw new ResponseStatusException(HttpStatus.CONFLICT,"活动超过在线对账范围，请使用离线对账");
        Map<Object,Object> evidence=new LinkedHashMap<>();
        try(org.springframework.data.redis.core.Cursor<Map.Entry<Object,Object>> cursor=redis.opsForHash().scan(reservationsKey(activity),
                org.springframework.data.redis.core.ScanOptions.scanOptions().count(256).build())) {
            while(cursor.hasNext()) { Map.Entry<Object,Object> entry=cursor.next(); evidence.put(entry.getKey(),entry.getValue());
                if(evidence.size()>LIMIT) throw new ResponseStatusException(HttpStatus.CONFLICT,"活动超过在线对账范围，请使用离线对账"); }
        }
        long version=num(a,"version");
        Long total=db.queryForObject("SELECT COUNT(*) FROM token_order WHERE activity_id=?",Long.class,activity);
        if(total==null || total>LIMIT)throw new ResponseStatusException(HttpStatus.CONFLICT,"活动超过在线对账范围，请使用离线对账");
        // Since T2 an order row no longer implies "the unit is sold": a CLOSED order has
        // already refunded MySQL stock and may or may not have released Redis yet. So we
        // need the status, not just the id set. (see docs/T2-超时关单设计方案.md §9)
        Map<String,String> orderStatus=new HashMap<>();
        for(Map<String,Object> o:db.queryForList("SELECT CAST(id AS CHAR) AS id,status FROM token_order WHERE activity_id=?",activity))
            orderStatus.put(o.get("id").toString(),o.get("status").toString());
        List<Map<String,Object>> tasks=db.queryForList("SELECT CAST(d.order_id AS CHAR) AS orderId,t.state,t.last_error AS reason FROM token_stock_task t JOIN token_order_decision d ON t.order_id=d.order_id WHERE d.activity_id=? ORDER BY t.order_id LIMIT 10001",activity);
        if(tasks.size()>LIMIT)throw new ResponseStatusException(HttpStatus.CONFLICT,"补偿任务超过在线对账范围");
        long reserve=0, released=0, inflight=0, pendingComp=0, pendingClose=0, closedOrders=0;
        Map<String,String> tasksById=new HashMap<>(); for(Map<String,Object> t:tasks) tasksById.put(t.get("orderId").toString(),t.get("state").toString());
        List<String> inflightOrders=new ArrayList<>(), mismatches=new ArrayList<>();
        for(Map.Entry<Object,Object> pair:evidence.entrySet()){
            String id=pair.getKey().toString(), value=pair.getValue().toString();
            String status=orderStatus.get(id);
            if(value.matches("[1-9][0-9]*:"+version+":RELEASED")) {
                released++;
                // RELEASED + an order that still holds stock = the unit was handed back
                // twice. RELEASED + CLOSED is the normal end state of a timeout close.
                if(status!=null && !"CLOSED".equals(status)) mismatches.add(id+":RELEASED_WITH_ORDER");
            }
            else if(value.matches("[1-9][0-9]*:"+version+":RESERVED")) {
                reserve++;
                if(status==null){inflightOrders.add(id); if(tasksById.containsKey(id))pendingComp++;else inflight++;}
                // CLOSED but Redis not released yet: expected, and bounded by the task
                // table. It must be subtracted from the expected Redis stock, otherwise
                // every in-flight close would look like a drift.
                else if("CLOSED".equals(status)) pendingClose++;
                if("DONE".equals(tasksById.get(id)))mismatches.add(id+":DONE_WITH_UNRELEASED_RESERVATION");
            } else mismatches.add(id+":INVALID_VERSION_OR_RECEIPT");
        }
        long sold=0;
        for(String s:orderStatus.values()){ if("CLOSED".equals(s)) closedOrders++; else sold++; }
        String raw=redis.opsForValue().get(tokenStockKey(activity));
        Long live=(raw!=null && raw.matches("0|[1-9][0-9]{0,9}"))?Long.valueOf(raw):null;
        long sql=num(a,"stock"), initial=num(a,"initial_stock"), expected=sql-inflight-pendingComp-pendingClose;
        List<String> reasons=new ArrayList<>();
        // "Held by MySQL" is now sold + not-yet-released closes, not "has an order row".
        if(initial-sql!=sold)reasons.add("MYSQL_STOCK_ORDER_MISMATCH");
        if(live==null)reasons.add("REDIS_STOCK_MISSING_OR_INVALID");
        else if(live!=expected)reasons.add("REDIS_STOCK_EXCLUDING_KNOWN_RESERVATIONS_DIFFERS");
        if(!mismatches.isEmpty())reasons.add("RESERVATION_OR_TASK_MISMATCH");
        // UNPAID_OVERDUE: an order past the timeout that is still open means the close
        // job is not running or keeps failing (e.g. activity re-published -> rollback).
        // This is a warning about the *job*, not about this activity's numbers.
        Long overdue=db.queryForObject("SELECT COUNT(*) FROM token_order WHERE activity_id=? AND status='UNPAID' AND create_time < TIMESTAMPADD(SECOND, ?, NOW())",Long.class,activity,-payTimeoutSeconds);
        if(overdue!=null && overdue>0)reasons.add("UNPAID_OVERDUE");
        Map<String,Object> report=new LinkedHashMap<>();
        report.put("activityId",Long.toString(activity)); report.put("version",version); report.put("initialStock",initial);
        report.put("mysqlStock",sql); report.put("redisStock",live); report.put("expectedRedisStock",expected);
        report.put("orders",orderStatus.size());report.put("soldOrders",sold);report.put("closedOrders",closedOrders);
        report.put("reservedReceipts",reserve);report.put("releasedReceipts",released);
        report.put("inflight",inflight);report.put("pendingCompensationReservations",pendingComp);
        report.put("pendingCloseReservations",pendingClose);report.put("uncommittedOrderIds",inflightOrders);
        report.put("tasks",tasks);report.put("reasons",reasons);report.put("evidenceMismatches",mismatches);
        report.put("classification",reasons.isEmpty()?"CONSISTENT_SAMPLE":"REVIEW_REPEAT_SAMPLE_OR_LEGACY");
        return report;
    }
}
