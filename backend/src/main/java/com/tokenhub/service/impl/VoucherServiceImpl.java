package com.tokenhub.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.tokenhub.dto.Result;
import com.tokenhub.entity.Voucher;
import com.tokenhub.mapper.VoucherMapper;
import com.tokenhub.entity.SeckillVoucher;
import com.tokenhub.service.ISeckillVoucherService;
import com.tokenhub.service.IVoucherService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.annotation.Resource;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;

import static com.tokenhub.utils.RedisConstants.*;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 77
 * @since 2026-11-27
 */
@Slf4j
@Service
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {
    private static final DefaultRedisScript<Long> PUBLISH = new DefaultRedisScript<>();
    static {
        PUBLISH.setLocation(new ClassPathResource("publish-seckill.lua"));
        PUBLISH.setResultType(Long.class);
    }

    @Value("${tokenhub.orders.activity-zone:Asia/Shanghai}")
    private String activityZone;

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public Result queryVoucherOfShop(Long shopId) {
        // 查询优惠券信息
        List<Voucher> vouchers = getBaseMapper().queryVoucherOfShop(shopId);
        for (Voucher voucher : vouchers) {
            if (!Integer.valueOf(1).equals(voucher.getType())) continue;
            String id = voucher.getId().toString();
            String stock = readStock(SECKILL_STOCK_KEY + id);
            String key = SECKILL_ACTIVITY_KEY + id;
            boolean valid = false;
            try {
                if (stock != null && org.springframework.data.redis.connection.DataType.HASH.equals(stringRedisTemplate.type(key))) {
                    List<Object> times = stringRedisTemplate.opsForHash().multiGet(key, Arrays.<Object>asList("beginEpoch", "endEpoch"));
                    long start = Long.parseLong(String.valueOf(times.get(0)));
                    long end = Long.parseLong(String.valueOf(times.get(1)));
                    valid = start > 0 && start < end && end < 1000000000000L;
                }
            } catch (NumberFormatException ignored) { /* invalid configuration */ }
            voucher.setActivityConfigured(valid);
            if (valid) voucher.setStock(Integer.valueOf(stock));
        }
        return Result.ok(vouchers);
    }

    private String readStock(String key) {
        if (!org.springframework.data.redis.connection.DataType.STRING.equals(stringRedisTemplate.type(key))) return null;
        String value = stringRedisTemplate.opsForValue().get(key);
        if (value == null || !value.matches("0|[1-9][0-9]{0,9}")) return null;
        return Long.parseLong(value) <= Integer.MAX_VALUE ? value : null;
    }

    @Override
    @Transactional
    public void addSeckillVoucher(Voucher voucher) {
        if (!Integer.valueOf(1).equals(voucher.getType()) || voucher.getStock() == null || voucher.getStock() < 0
                || voucher.getBeginTime() == null || voucher.getEndTime() == null) {
            throw new IllegalArgumentException("Invalid seckill voucher configuration");
        }
        ZoneId zone = ZoneId.of(activityZone);
        long begins = voucher.getBeginTime().atZone(zone).toEpochSecond();
        long ends = voucher.getEndTime().atZone(zone).toEpochSecond();
        if (begins <= 0 || ends <= begins) throw new IllegalArgumentException("Invalid seckill activity window");
        if (!save(voucher) || !seckillVoucherService.save(new SeckillVoucher()
                .setVoucherId(voucher.getId()).setStock(voucher.getStock())
                .setBeginTime(voucher.getBeginTime()).setEndTime(voucher.getEndTime()))) {
            throw new IllegalStateException("Failed to persist seckill voucher");
        }
        String id = voucher.getId().toString();
        String stock = voucher.getStock().toString();
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                try {
                    Long published = stringRedisTemplate.execute(PUBLISH,
                            Arrays.asList(SECKILL_STOCK_KEY + id, SECKILL_ACTIVITY_KEY + id, SECKILL_ORDER_KEY + id),
                            stock, Long.toString(begins), Long.toString(ends));
                    if (!Long.valueOf(1).equals(published)) {
                        log.error("Committed seckill voucher needs publication review: voucher={}, reason=KEY_ALREADY_EXISTS", id);
                    }
                } catch (RuntimeException e) {
                    // MySQL is already committed. Do not claim rollback or blindly overwrite Redis.
                    log.error("Committed seckill voucher needs publication review: voucher={}", id, e);
                }
            }
        });
    }
}
