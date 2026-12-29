package com.tokenhub.service.impl;

import cn.hutool.core.bean.copier.CopyOptions;
import cn.hutool.core.lang.UUID;
import cn.hutool.core.util.RandomUtil;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.tokenhub.dto.LoginFormDTO;
import com.tokenhub.dto.Result;
import com.tokenhub.entity.User;
import com.tokenhub.mapper.UserMapper;
import com.tokenhub.service.IUserService;
import com.tokenhub.utils.RegexUtils;
import com.tokenhub.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.BitFieldSubCommands;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import javax.servlet.http.HttpSession;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.tokenhub.utils.RedisConstants.*;
import static com.tokenhub.utils.SystemConstants.USER_NICK_NAME_PREFIX;
import cn.hutool.core.bean.BeanUtil;
import com.tokenhub.dto.UserDTO;
/**
 * <p>
 * 服务实现类
 * </p>
 *
 * @author 77
 * @since 2026-11-20
 */
@Slf4j
@Service
public class UserServiceImpl extends ServiceImpl<UserMapper, User> implements IUserService {
    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /**
     * T1："发码"与"存码 + 记冷却 + 清失败计数"必须原子完成。
     * 脚本返回 1 表示该手机号还在 60 秒冷却里。
     */
    private static final DefaultRedisScript<Long> SEND_CODE = new DefaultRedisScript<>();
    /**
     * T1："读码 + 比对 + 删码 + 计失败次数"必须原子完成，否则同一验证码可重放、
     * 或两个并发请求同时通过校验拿到两套 token。
     */
    private static final DefaultRedisScript<Long> VERIFY_CODE = new DefaultRedisScript<>();
    static {
        SEND_CODE.setLocation(new ClassPathResource("send-code.lua"));
        SEND_CODE.setResultType(Long.class);
        VERIFY_CODE.setLocation(new ClassPathResource("verify-code.lua"));
        VERIFY_CODE.setResultType(Long.class);
    }

    @Override
    public Result sendCode(String phone, HttpSession session) {
        //1.校验手机号
        if (RegexUtils.isPhoneInvalid(phone)) {
            //2.如果不符合，返回错误信息
            return Result.fail("手机号格式错误！");
        }

        //3.符合，生成验证码
        String code = RandomUtil.randomNumbers(6);

        //4.原子完成：冷却判定 -> 存码 -> 记冷却 -> 清失败计数（T1）
        Long ret = stringRedisTemplate.execute(SEND_CODE,
                Arrays.asList(LOGIN_CODE_KEY + phone,
                        LOGIN_CODE_COOLDOWN_KEY + phone,
                        LOGIN_CODE_FAIL_KEY + phone),
                code,
                String.valueOf(TimeUnit.MINUTES.toSeconds(LOGIN_CODE_TTL)),
                String.valueOf(LOGIN_CODE_COOLDOWN));
        if (ret == null) {
            throw new IllegalStateException("No result returned from the send-code script");
        }
        if (ret == 1L) {
            return Result.fail("验证码发送过于频繁，请 60 秒后再试");
        }

        //5.发送验证码
        log.debug("发送短信验证码成功，验证码：{}",code);

        //返回ok
        return Result.ok();
    }

    @Override
    public Result login(LoginFormDTO loginForm, HttpSession session) {
        //1.校验手机号
        String phone = loginForm.getPhone();
        if (RegexUtils.isPhoneInvalid(phone)) {
            //2.如果不符合，返回错误信息
            return Result.fail("手机号格式错误！");
        }

        //3.原子校验验证码：通过则码被删除，不可能重放（T1）
        String code = loginForm.getCode();
        Long ret = stringRedisTemplate.execute(VERIFY_CODE,
                Arrays.asList(LOGIN_CODE_KEY + phone, LOGIN_CODE_FAIL_KEY + phone),
                code == null ? "" : code,
                String.valueOf(LOGIN_CODE_MAX_ATTEMPTS),
                String.valueOf(TimeUnit.MINUTES.toSeconds(LOGIN_CODE_FAIL_TTL)));
        if (ret == null) {
            throw new IllegalStateException("No result returned from the verify-code script");
        }
        switch (ret.intValue()) {
            case 0: break;
            case 1: return Result.fail("验证码已过期，请重新获取");
            case 3: return Result.fail("验证码错误次数过多，请重新获取验证码");
            default: return Result.fail("验证码错误");
        }

        //4.校验通过，根据手机号查询用户select * from tb_user where phone = ？
        User user = query().eq("phone", phone).one();
        //5.判断用户是否存在
        if (user == null) {
            //6.不存在，创建新用户保存
            user = createUserWithPhone(phone);
        }

        //7.保存用户信息到session中
        //7.1.随机生成token,作为登录令牌
        String token = UUID.randomUUID().toString(true);
        //7.2将User对象转化为hash
        UserDTO userDTO = BeanUtil.copyProperties(user, UserDTO.class);
        Map<String, Object> userMap = BeanUtil.beanToMap(userDTO,new HashMap<>(),
                CopyOptions.create().setIgnoreNullValue(true).setFieldValueEditor((fieldName,fieldValue) -> fieldValue.toString()));

        //7.3存储
        String tokenKey = LOGIN_USER_KEY + token;
        stringRedisTemplate.opsForHash().putAll(tokenKey,userMap);
        //7.4设置token有效期
        stringRedisTemplate.expire(tokenKey,LOGIN_USER_TTL,TimeUnit.MINUTES);


        //8.返回token
        return Result.ok(token);
    }

    @Override
    public Result sign() {
        //获取当前登录用户
        Long userId = UserHolder.getUser().getId();
        //获取日期
        LocalDateTime now = LocalDateTime.now();
        //拼接key
        String keySuffix = now.format(DateTimeFormatter.ofPattern(":yyyyMM"));
        String key = USER_SIGN_KEY + userId + keySuffix;
        //获取今天是本月第几天
        int dayOfMonth = now.getDayOfMonth();
        //写入redis SETBIT key offset 1
        stringRedisTemplate.opsForValue().setBit(key,dayOfMonth - 1,true);
        return Result.ok();
    }

    @Override
    public Result signCount() {
        //获取当前登录用户
        Long userId = UserHolder.getUser().getId();
        //获取日期
        LocalDateTime now = LocalDateTime.now();
        //拼接key
        String keySuffix = now.format(DateTimeFormatter.ofPattern(":yyyyMM"));
        String key = USER_SIGN_KEY + userId + keySuffix;
        //获取今天是本月第几天
        int dayOfMonth = now.getDayOfMonth();
        //获取本月截止今天为止所有的签到记录，返回的是一个十进制的数字
        List<Long> result = stringRedisTemplate.opsForValue().bitField(
                key,
                BitFieldSubCommands.create()
                        .get(BitFieldSubCommands.BitFieldType.unsigned(dayOfMonth)).valueAt(0)
        );
        if (result == null || result.isEmpty()) {
            //没有任何签到结果
            return Result.ok(0);
        }
        Long num = result.get(0);
        if (num == null || num == 0) {
            return Result.ok(0);
        }
        //循环遍历
        int count = 0;
        while (true){
            //让这个数字与1做与运算，得到数字的最后一个bit位  //判断这个bit位是否为0
            if ((num & 1) == 0){
                //如果为0，说明未签到，结束
                break;
            }else {
                //如果不为0，说明已签到，计数器+1
                count++;
            }
            //把数字右移一位，抛弃最后一个bit位，继续下一个bit位
            num >>>= 1;
        }
        return Result.ok(count);
    }

    private User createUserWithPhone(String phone) {
        //1.创建用户
        User user = new User();
        user.setPhone(phone);
        user.setNickName(USER_NICK_NAME_PREFIX + RandomUtil.randomString(10));
        //2.保存用户
        save(user);
        return user;
    }
}
