package com.tokenhub.service;

import com.tokenhub.entity.ShopType;
import com.baomidou.mybatisplus.extension.service.IService;

import java.util.List;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 77
 * @since 2026-11-23
 */
public interface IShopTypeService extends IService<ShopType> {

    List<ShopType> TypeList();
}
