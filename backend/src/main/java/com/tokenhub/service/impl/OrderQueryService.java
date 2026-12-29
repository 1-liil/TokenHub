package com.tokenhub.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.tokenhub.dto.OrderView;
import com.tokenhub.entity.VoucherOrder;
import com.tokenhub.mapper.VoucherOrderMapper;
import com.tokenhub.utils.RedisConstants;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class OrderQueryService {
    private final VoucherOrderMapper orders;
    private final StringRedisTemplate redis;
    private final org.springframework.jdbc.core.JdbcTemplate db;
    private final boolean tokenMode;
    @org.springframework.beans.factory.annotation.Value("${tokenhub.orders.domain-v06:false}") private boolean v06;
    @org.springframework.beans.factory.annotation.Value("${tokenhub.orders.mock-settlement:false}") private boolean mockEnabled;
    private static final String TOKEN_SELECT = "select id,convert(package_name using utf8mb4) collate utf8mb4_unicode_ci as package_name,amount_cents,token_count,model_key,provider_code,activity_title,activity_id,activity_version,create_time,status,'TOKEN' as source from token_order where user_id=?";
    private static final String LEGACY_SELECT = "select id,convert(package_name using utf8mb4) collate utf8mb4_unicode_ci,amount_cents,null,null,null,null,null,null,create_time,case when status=1 then 'UNPAID' else 'UNKNOWN' end,'LEGACY_VOUCHER' from tb_voucher_order where user_id=?";
    private String tokens() { return v06 ? TOKEN_SELECT.replace(" as source from", " as source, model_id, settled_at from") : TOKEN_SELECT; }
    private String combined() { return "select * from ("+tokens()+" union all "+(v06?LEGACY_SELECT.replace("'LEGACY_VOUCHER' from","'LEGACY_VOUCHER',null,null from"):LEGACY_SELECT)+") orders"; }

    public OrderQueryService(VoucherOrderMapper orders, StringRedisTemplate redis, org.springframework.jdbc.core.JdbcTemplate db,
                             @org.springframework.beans.factory.annotation.Value("${tokenhub.orders.domain-v05:false}") boolean tokenMode) {
        this.orders = orders;
        this.redis = redis;
        this.db = db;
        this.tokenMode = tokenMode;
    }

    private OrderView tokenView(java.sql.ResultSet r, int n) throws java.sql.SQLException {
        OrderView dto = new OrderView();
        dto.setOrderId(r.getString("id")); dto.setPackageName(r.getString("package_name"));
        dto.setAmountCents(nullableLong(r,"amount_cents")); dto.setTokenCount(nullableLong(r,"token_count"));
        dto.setModelKey(r.getString("model_key")); dto.setProviderCode(r.getString("provider_code"));
        dto.setActivityTitle(r.getString("activity_title")); dto.setActivityId(nullableLong(r,"activity_id"));
        Long version = nullableLong(r,"activity_version");
        dto.setActivityVersion(version == null ? null : version.intValue()); dto.setOrderSource(r.getString("source"));
        dto.setCreateTime(r.getTimestamp("create_time").toLocalDateTime()); dto.setOrderStatus(r.getString("status"));
        if(v06){dto.setModelId(r.getString("model_id")); java.sql.Timestamp ts=r.getTimestamp("settled_at");
            dto.setSettledAt(ts==null?null:ts.toLocalDateTime()); dto.setMockPayEligible(mockEnabled && dto.getModelId()!=null && "UNPAID".equals(dto.getOrderStatus()));}
        return dto;
    }

    private static Long nullableLong(java.sql.ResultSet r, String column) throws java.sql.SQLException {
        long value=r.getLong(column); return r.wasNull() ? null : value;
    }

    public Map<String, Object> list(Long user, long page, long size) {
        if (tokenMode) {
            Map<String,Object> data = new LinkedHashMap<>();
            data.put("items", db.query(combined() + " order by create_time desc,id desc limit ? offset ?", this::tokenView, user, user, size, (page-1)*size));
            data.put("total", db.queryForObject("select (select count(*) from token_order where user_id=?)+(select count(*) from tb_voucher_order where user_id=?)", Long.class, user, user));
            data.put("page",page); data.put("size",size); return data;
        }
        Page<VoucherOrder> rows = orders.selectPage(new Page<>(page, size), owner(user)
                .orderByDesc("create_time", "id"));
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("items", rows.getRecords().stream().map(OrderQueryService::view).collect(Collectors.toList()));
        data.put("total", rows.getTotal());
        data.put("page", page);
        data.put("size", size);
        return data;
    }

    public OrderView detail(Long user, Long id) {
        if (tokenMode) {
            java.util.List<OrderView> found = db.query(tokens() + " and id=?", this::tokenView, user, id);
            if (!found.isEmpty()) return found.get(0);
            VoucherOrder legacy = orders.selectOne(owner(user).eq("id", id));
            if (legacy == null) return null;
            OrderView dto = view(legacy);
            dto.setOrderSource("LEGACY_VOUCHER");
            return dto;
        }
        VoucherOrder row = orders.selectOne(owner(user).eq("id", id));
        return row == null ? null : view(row);
    }

    public Map<String, Object> status(Long user, Long id) {
        // MySQL is authoritative. Read the evidence first, then check MySQL to narrow the commit race.
        String evidence = redis.opsForValue().get(tokenMode ? RedisConstants.tokenStateKey(user.toString(), id.toString())
                : RedisConstants.orderStateKey(user.toString(), id.toString()));
        OrderView order = detail(user, id);
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("orderId", id.toString());
        if (order != null) {
            status.put("status", "CREATED");
            status.put("order", order);
        } else if (evidence != null && evidence.matches("[1-9][0-9]*:ACCEPTED")) {
            status.put("status", "ACCEPTED");
        } else if (evidence != null && evidence.matches("[1-9][0-9]*:FAILED:[A-Z_:]+")) {
            status.put("status", "FAILED");
            status.put("reason", evidence.split(":", 3)[2]);
        } else {
            return null;
        }
        return status;
    }

    private static QueryWrapper<VoucherOrder> owner(Long user) {
        return new QueryWrapper<VoucherOrder>().eq("user_id", user);
    }

    private static OrderView view(VoucherOrder row) {
        OrderView dto = new OrderView();
        dto.setOrderId(row.getId().toString());
        dto.setPackageName(row.getPackageName());
        dto.setAmountCents(row.getAmountCents());
        dto.setCreateTime(row.getCreateTime());
        // V0.4 only creates unpaid orders. Do not infer payment or quota credit from a successful insert.
        dto.setOrderStatus(Integer.valueOf(1).equals(row.getStatus()) ? "UNPAID" : "UNKNOWN");
        return dto;
    }
}
