package com.tokenhub.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.List;

@Slf4j
@Configuration
@EnableScheduling
@ConditionalOnProperty(name="tokenhub.orders.domain-v06",havingValue="true")
public class TokenStockScheduler {
    private final TokenStockCompensation stock;
    private final TokenOrderCloseService closeService;

    @Value("${tokenhub.orders.close-scan-enabled:true}") private boolean closeScanEnabled;
    @Value("${tokenhub.orders.close-scan-limit:50}") private int closeScanLimit;

    public TokenStockScheduler(TokenStockCompensation stock,TokenOrderCloseService closeService){
        this.stock=stock; this.closeService=closeService;
    }

    /** A-class and B-class stock tasks: execute one by one, oldest first. */
    @Scheduled(fixedDelay=2000L)
    public void reconcileTasks(){
        for(Long order:stock.due()){
            try { stock.execute(order); }
            catch(RuntimeException e){ log.error("Stock task will retry: order={}",order,e); }
        }
    }

    /**
     * Close unpaid orders (T2).
     *
     * <p>Kept separate from {@link #reconcileTasks()}: closing writes to three tables
     * and can fail for business reasons (activity re-published), while task execution
     * only talks to Redis. Mixing them would make one failing close delay every
     * release queued behind it.
     *
     * <p>Failures are logged at WARN without a stack trace. An order that cannot be
     * closed is retried every interval, so a full stack each round would bury the
     * lines that matter. The order stays {@code UNPAID} and stays visible to
     * {@code GET /admin/orders}, so a quiet log here is not information loss.
     */
    @Scheduled(fixedDelayString="${tokenhub.orders.close-scan-interval-ms:2000}")
    public void closeExpiredOrders(){
        if(!closeScanEnabled) return;
        List<Long> ids;
        try { ids=closeService.dueIds(closeScanLimit); }
        catch(RuntimeException e){ log.error("Close scan failed",e); return; }
        int closed=0;
        for(Long id:ids){
            try {
                if(closeService.closeTimeout(id)==TokenOrderCloseService.Outcome.CLOSED) closed++;
            } catch(IllegalStateException e){
                log.warn("Order not closable this round: {}",e.getMessage());
            } catch(RuntimeException e){
                log.error("Close attempt failed: order={}",id,e);
            }
        }
        if(closed>0) log.info("Closed {} unpaid order(s) past the {}s timeout",closed,closeService.getPayTimeoutSeconds());
    }
}
