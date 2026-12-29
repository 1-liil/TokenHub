package com.tokenhub.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.tokenhub.dto.LoginFormDTO;
import com.tokenhub.dto.Result;
import com.tokenhub.entity.User;

import javax.servlet.http.HttpSession;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 77
 * @since 2026-11-20
 */
public interface IUserService extends IService<User> {

    Result sendCode(String phone, HttpSession session);

    Result login(LoginFormDTO loginForm, HttpSession session);

    Result sign();

    Result signCount();
}
