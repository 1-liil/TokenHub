package com.tokenhub.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.tokenhub.dto.Result;
import com.tokenhub.entity.VoucherOrder;
import com.tokenhub.mapper.VoucherOrderMapper;
import com.tokenhub.service.IVoucherOrderService;
import com.tokenhub.utils.RedisIdWorker;
import com.tokenhub.utils.UserHolder;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.Arrays;

import static com.tokenhub.utils.RedisConstants.SECKILL_ACTIVITY_KEY;
import static com.tokenhub.utils.RedisConstants.SECKILL_ORDER_KEY;
import static com.tokenhub.utils.RedisConstants.SECKILL_STOCK_KEY;

@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {
    private static final DefaultRedisScript<Long> RESERVE = new DefaultRedisScript<>();
    static {
        RESERVE.setLocation(new ClassPathResource("seckill.lua"));
        RESERVE.setResultType(Long.class);
    }

    private final RedisIdWorker redisIdWorker;
    private final StringRedisTemplate redis;
    private final VoucherOrderStreamWorker worker;

    public VoucherOrderServiceImpl(RedisIdWorker redisIdWorker, StringRedisTemplate redis, VoucherOrderStreamWorker worker) {
        this.redisIdWorker = redisIdWorker;
        this.redis = redis;
        this.worker = worker;
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        if (voucherId == null || voucherId < 1) return Result.fail("无效的活动编号");
        if (worker.isTokenMode()) return Result.fail("旧优惠券入口已关闭，请使用抢购活动");
        if (!worker.isReady()) return Result.fail("订单服务未就绪，请稍后重试");
        String userId = UserHolder.getUser().getId().toString();
        String orderId = Long.toString(redisIdWorker.nextId("order"));
        Long code = redis.execute(RESERVE, Arrays.asList(SECKILL_STOCK_KEY + voucherId,
                        SECKILL_ORDER_KEY + voucherId, VoucherOrderStreamWorker.STREAM, SECKILL_ACTIVITY_KEY + voucherId,
                        com.tokenhub.utils.RedisConstants.orderStateKey(userId, orderId)),
                voucherId.toString(), userId, orderId);
        return reservationResult(code, orderId);
    }

    static Result reservationResult(Long code, String orderId) {
        if (code == null) throw new IllegalStateException("No result returned from the order reservation script");
        switch (code.intValue()) {
            case 0: return Result.ok(orderId); // Accepted asynchronously; keep all 64 bits across JSON/JS.
            case 1: return Result.fail("库存不足");
            case 2: return Result.fail("不能重复下单");
            case 3: return Result.fail("秒杀库存未初始化");
            case 4: return Result.fail("秒杀库存配置异常");
            case 5: return Result.fail("秒杀活动配置未就绪或无效");
            case 6: return Result.fail("秒杀尚未开始");
            case 7: return Result.fail("秒杀已结束");
            case 8: return Result.fail("秒杀数据状态异常，请稍后重试");
            case 9: return Result.fail("订单暂未受理，请稍后重试");
            default: throw new IllegalStateException("Unknown reservation code: " + code);
        }
    }
}
