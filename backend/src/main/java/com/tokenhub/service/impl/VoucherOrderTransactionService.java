package com.tokenhub.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import com.tokenhub.entity.SeckillVoucher;
import com.tokenhub.entity.VoucherOrder;
import com.tokenhub.mapper.SeckillVoucherMapper;
import com.tokenhub.mapper.VoucherOrderMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class VoucherOrderTransactionService {
    public enum Outcome { CREATED, ALREADY_COMMITTED, ORDER_ID_CONFLICT, ALREADY_PURCHASED, STOCK_UNAVAILABLE, TERMINATED }

    private final VoucherOrderMapper orders;
    private final SeckillVoucherMapper stock;
    private final com.tokenhub.mapper.VoucherMapper vouchers;

    public VoucherOrderTransactionService(VoucherOrderMapper orders, SeckillVoucherMapper stock,
                                          com.tokenhub.mapper.VoucherMapper vouchers) {
        this.orders = orders;
        this.stock = stock;
        this.vouchers = vouchers;
    }

    @Transactional(timeout = 15, rollbackFor = Exception.class)
    public Outcome createOrder(VoucherOrder order) {
        VoucherOrder existing = orders.selectById(order.getId());
        if (existing != null) {
            return order.getUserId().equals(existing.getUserId()) && order.getVoucherId().equals(existing.getVoucherId())
                    ? Outcome.ALREADY_COMMITTED : Outcome.ORDER_ID_CONFLICT;
        }
        if (orders.selectCount(new QueryWrapper<VoucherOrder>()
                .eq("user_id", order.getUserId()).eq("voucher_id", order.getVoucherId())) > 0) {
            return Outcome.ALREADY_PURCHASED;
        }
        com.tokenhub.entity.Voucher voucher = vouchers.selectById(order.getVoucherId());
        if (voucher == null || voucher.getTitle() == null || voucher.getPayValue() == null) return Outcome.STOCK_UNAVAILABLE;
        order.setPackageName(voucher.getTitle()).setAmountCents(voucher.getPayValue());
        int updated = stock.update(null, new UpdateWrapper<SeckillVoucher>()
                .setSql("stock = stock - 1").eq("voucher_id", order.getVoucherId()).gt("stock", 0));
        if (updated == 0) return Outcome.STOCK_UNAVAILABLE;
        if (updated != 1 || orders.insert(order) != 1) {
            throw new IllegalStateException("Unexpected affected-row count in voucher order transaction");
        }
        // Unique-key races raise an exception: the stock update rolls back. A later attempt reclassifies
        // the now-committed row as an exact replay or a distinct purchase.
        return Outcome.CREATED;
    }
}
