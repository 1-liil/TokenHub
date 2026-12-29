package com.tokenhub.service.impl;

import com.tokenhub.dto.Result;
import com.tokenhub.utils.RedisIdWorker;
import com.tokenhub.utils.UserHolder;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import java.util.Arrays;
import static com.tokenhub.utils.RedisConstants.*;

@Service
public class TokenTradeService {
    private static final DefaultRedisScript<Long> RESERVE = new DefaultRedisScript<>();
    static { RESERVE.setLocation(new ClassPathResource("seckill.lua")); RESERVE.setResultType(Long.class); }
    private final VoucherOrderStreamWorker worker;
    private final TokenCatalogService catalog;
    private final RedisIdWorker ids;
    private final StringRedisTemplate redis;
    public TokenTradeService(VoucherOrderStreamWorker worker,TokenCatalogService catalog,RedisIdWorker ids,StringRedisTemplate redis) {
        this.worker=worker; this.catalog=catalog; this.ids=ids; this.redis=redis;
    }
    public Result reserve(long activity) {
        if (activity < 1 || !worker.isTokenMode() || !worker.isReady()) return Result.fail("活动或订单服务未就绪");
        if (!catalog.salable(activity)) {
            // 区分下架/未发布与普通不可售，避免用户看到含糊提示
            String status = catalog.status(activity);
            if ("CLOSED".equals(status)) return Result.fail("活动已下架");
            if ("DRAFT".equals(status)) return Result.fail("活动尚未发布");
            return Result.fail(status == null ? "活动不存在" : "活动不可购买");
        }
        String user=UserHolder.getUser().getId().toString();
        String order=Long.toString(ids.nextId("order"));
        if (worker.isV06()) {
            Long value=redis.execute(RESERVE,Arrays.asList(tokenStockKey(activity),tokenBuyersKey(activity),TOKEN_STREAM_V2,
                    tokenActivityKey(activity),tokenStateKey(user,order),tokenReceiptKey(order),ownersKey(activity),reservationsKey(activity)),
                    Long.toString(activity),user,order,"2");
            return VoucherOrderServiceImpl.reservationResult(value,order);
        }
        Long code=redis.execute(RESERVE,Arrays.asList(tokenStockKey(activity),tokenBuyersKey(activity),TOKEN_STREAM,
                tokenActivityKey(activity),tokenStateKey(user,order),tokenReceiptKey(order)),Long.toString(activity),user,order,"1");
        return VoucherOrderServiceImpl.reservationResult(code,order);
    }
}
