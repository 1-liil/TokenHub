/* ==========================================================================
   TokenHub API 层
   依赖：common.js（已配置 axios.baseURL = "/api"、authorization 注入、401 跳转）
   说明：common.js 的响应拦截器返回的是整个 Result 对象 { success, errorMsg, data, total }，
        因此这里统一解包为 Result.data，页面不再关心 Result 包装。
   约束：不修改 common.js，仅在其之上做一层语义化封装。
   ========================================================================== */
(function (window) {
  "use strict";

  if (!window.axios) {
    console.error("[TokenHub] axios 未加载，请先引入 js/axios.min.js 与 js/common.js");
    return;
  }

  // 抓取与秒杀链路比原 2000ms 更需要容忍，统一放宽（可随时改回）
  window.axios.defaults.timeout = 8000;

  var UNIMPLEMENTED = "接口未接入";

  /**
   * 未实现接口：统一 reject 带 unimplemented 标记的错误，
   * 页面据此渲染「接口未接入」而不是弹错误提示，也绝不返回假数据。
   */
  function notImplemented(name) {
    var err = new Error(UNIMPLEMENTED + "：" + name);
    err.unimplemented = true;
    return Promise.reject(err);
  }

  /**
   * 统一错误对象：所有失败路径最终都返回 Error 实例。
   * 覆盖四种来源：
   * 1) common.js 以字符串 reject 的后端业务错误（errorMsg）
   * 2) 未经过拦截器的 AxiosError（请求拦截器异常等）
   * 3) 自定义 unimplemented 错误（原样透传，保留标记）
   * 4) 其他未知异常（兜底，不吞掉）
   */
  function normalize(err) {
    if (err && err.unimplemented) return err;

    if (err instanceof Error) {
      if (!err.message) err.message = "请求失败，请稍后重试";
      return err;
    }

    if (typeof err === "string") {
      var text = err.trim() || "请求失败，请稍后重试";
      var wrapped = new Error(text);
      // common.js 以字符串 reject，HTTP 状态码只留在文案里；这里还原出来，
      // 页面才能区分 401（登录失效）与 403（无权限），不必去改 common.js。
      var hit = /HTTP (\d{3})/.exec(text);
      if (hit) wrapped.status = Number(hit[1]);
      if (/登录已过期/.test(text)) wrapped.status = 401;
      return wrapped;
    }

    if (err && (err.isAxiosError || err.request || err.config)) {
      var status = err.response && err.response.status ? err.response.status : 0;
      var msg;
      if (status === 401) {
        msg = "登录已过期，请重新登录";
      } else if (status >= 500) {
        msg = "服务端异常（HTTP " + status + "）";
      } else if (status) {
        msg = "请求失败（HTTP " + status + "）";
      } else if (err.code === "ECONNABORTED") {
        msg = "请求超时，请稍后重试";
      } else {
        msg = "网络异常，无法连接服务端";
      }
      var axiosErr = new Error(msg);
      axiosErr.status = status;
      axiosErr.code = err.code;
      axiosErr.raw = err;
      return axiosErr;
    }

    var fallback = new Error("请求失败，请稍后重试");
    fallback.raw = err;
    return fallback;
  }

  function request(promise) {
    return promise.then(
      function (result) {
        return result ? result.data : null;
      },
      function (err) {
        throw normalize(err);
      }
    );
  }

  function get(url, config) {
    return request(window.axios.get(url, config));
  }

  function post(url, body, config) {
    return request(window.axios.post(url, body, config));
  }

  var api = {
    /* ---------------- 认证：已实现 ---------------- */

    sendCode: function (phone) {
      return post("/user/code?phone=" + encodeURIComponent(phone));
    },

    login: function (form) {
      return post("/user/login", form);
    },

    /** 服务端尚未实现，固定返回 fail；调用方需容错后清理本地登录态 */
    logout: function () {
      return post("/user/logout");
    },

    getUser: function () {
      return get("/user/me");
    },

    getUserInfo: function (userId) {
      return get("/user/info/" + userId);
    },

    /* ---------------- 模型 / 套餐：复用现有接口 ---------------- */

    /** 服务商 / 分类列表 GET /shop-type/list */
    listVendors: function () {
      return get("/shop-type/list");
    },

    /**
     * 模型列表 GET /shop/of/type
     * 注意：不要传 x / y，否则后端会走 Redis GEO 分支，未预热时返回空列表。
     */
    listModels: function (params) {
      return get("/shop/of/type", {
        params: {
          typeId: params.typeId,
          current: params.current || 1
        }
      });
    },

    /** 按名称搜索 GET /shop/of/name */
    searchModels: function (name, current) {
      return get("/shop/of/name", {
        params: { name: name || "", current: current || 1 }
      });
    },

    /** 模型详情 GET /shop/{id}（依赖 Redis 缓存，未命中会返回失败，调用方需降级） */
    getModel: function (shopId) {
      return get("/shop/" + shopId);
    },

    /** 套餐列表 GET /voucher/list/{shopId} */
    listPackages: function (shopId) {
      return get("/voucher/list/" + shopId);
    },

    /** 限量抢购 POST /voucher-order/seckill/{voucherId}，返回订单 id */
    seckill: function (voucherId) {
      return post("/voucher-order/seckill/" + voucherId, undefined, {
        transformResponse: function (body) {
          if (typeof body !== "string") return body;
          // Old servers emit this exact Result shape with a JSON number. Capture the digits before JSON.parse.
          var legacy = /^\s*\{\s*"success"\s*:\s*true\s*,\s*"data"\s*:\s*([1-9]\d*)\s*\}\s*$/.exec(body);
          if (legacy) return { success: true, data: legacy[1] };
          try { return JSON.parse(body); } catch (e) { return body; }
        }
      }).then(function (id) {
        if (typeof id === "string" && /^[1-9]\d*$/.test(id)) return id;
        if (Number.isSafeInteger(id) && id > 0) return String(id);
        throw new Error("请求已返回，但订单编号无法准确读取，请勿重复提交");
      });
    },

    /* ---------------- 额度账户 / 订单 ---------------- */

    listAccounts: function () {
      return get("/account/list").catch(function (err) {
        if (err.message === "请求失败（HTTP 404）") return notImplemented("额度账户");
        throw err;
      });
    },

    listTransactions: function (modelId, page, size) {
      return get("/account/transactions", {
        params: { modelId: modelId || undefined, page: page || 1, size: size || 20 }
      }).catch(function (err) {
        if (err.message === "请求失败（HTTP 404）") return notImplemented("额度流水");
        throw err;
      });
    },

    listOrders: function (page, size) {
      return get("/order/list", { params: { page: page || 1, size: size || 20 } });
    },

    getOrder: function (id) {
      return get("/order/" + encodeURIComponent(id));
    },

    getOrderStatus: function (id) {
      return get("/order/" + encodeURIComponent(id) + "/status");
    },

    mockPayOrder: function (id) {
      return post("/order/" + encodeURIComponent(id) + "/mock-pay");
    },

    /* ---------------- 活动管理（管理员） ---------------- */

    /** 管理员会话探测：非管理员由后端拦截器返回 403，前端据此隐藏入口 */
    adminSession: function () {
      return get("/admin/session");
    },

    /** 管理端活动列表：含草稿 / 已发布 / 已下架 */
    listAdminActivities: function () {
      return get("/admin/activities");
    },

    /** 创建活动：返回新活动 id，初始状态为 DRAFT（草稿） */
    createActivity: function (draft) {
      return post("/activities", draft);
    },

    /** 发布活动：DRAFT -> PUBLISHED，同时把库存快照写入 Redis */
    publishActivity: function (id) {
      return post("/activities/" + encodeURIComponent(id) + "/publish");
    },

    /** 下架活动：PUBLISHED -> CLOSED，只改数据库状态，不动 Redis 库存 */
    offlineActivity: function (id) {
      return post("/activities/" + encodeURIComponent(id) + "/offline");
    },

    getUsageStats: function () {
      return notImplemented("API 调用统计");
    }
  };

  /* ---------------- 展示工具 ---------------- */

  var util = {
    moneyYuan: function (value) {
      return value == null || value === "" || !isFinite(Number(value)) ? "--" : "¥" + Number(value).toFixed(2);
    },

    /**
     * 活动状态：全站唯一判定入口（禁止在别处再定义 activityState）。
     *
     * 返回态与后端 state 字段使用同一套词汇：
     *   pending 未开始 / running 抢购中 / soldout 已售罄 / ended 已结束
     *   offline 已下架 / unconfigured 活动未配置
     *
     * 判定顺序必须与 seckill.lua 保持一致：未开始 -> 已结束 -> 已售罄。
     * 后端 state 是最终判断依据；但时间相关状态在此按同一规则用「校正后的服务端时间」
     * 重新推导，避免页面长开时后端 state 过期、跨过开始/结束边界后不翻转。
     *
     * @param p   后端活动对象
     * @param now 毫秒时间戳，应传 Date.now() + 时钟偏差（见 syncClock）
     */
    activityState: function (p, now) {
      if (!p) return "unconfigured";
      // 非时间派生状态：直接采用后端结论，不本地推导
      if (p.state === "offline" || p.state === "draft" || p.status === "CLOSED") return "offline";
      if (p.state === "unconfigured") return "unconfigured";

      var stock = p.stock;
      var begin = Date.parse(p.beginTime);
      var end = Date.parse(p.endTime);
      if (p.activityConfigured !== true || !Number.isInteger(stock) || stock < 0 ||
          !isFinite(begin) || !isFinite(end) || begin >= end) return "unconfigured";

      var t = isFinite(now) ? now : Date.now();
      if (t < begin) return "pending";
      if (t >= end) return "ended";
      return stock > 0 ? "running" : "soldout";
    },

    /** 活动状态 -> 中文标签（唯一映射表） */
    activityText: function (state) {
      return {
        pending: "即将开始", running: "抢购中", soldout: "已售罄",
        ended: "已结束", offline: "已下架", draft: "草稿待发布", unconfigured: "活动未配置"
      }[state] || "未知";
    },

    /** 活动状态 -> Element UI tag 类型 */
    activityTag: function (state) {
      return {
        pending: "warning", running: "danger", soldout: "info",
        ended: "info", offline: "info", draft: "info", unconfigured: "info"
      }[state] || "info";
    },

    /**
     * 计算浏览器时钟与后端时钟的偏差（毫秒）。
     * 后端在活动对象上返回 serverNow（服务端毫秒时间戳），
     * 用「服务端时间 - 收到响应的本地时间」得到偏差，之后本地 now + skew 即为服务端时间。
     * beginTime / endTime 是带 Z 的 UTC ISO 串，Date.parse 按 UTC 解析，与时区无关。
     */
    clockSkew: function (rows) {
      var row = rows && rows.length ? rows[0] : rows;
      var server = row ? Number(row.serverNow) : NaN;
      return isFinite(server) && server > 0 ? server - Date.now() : 0;
    },

    watchOrder: function (id, update) {
      var attempts = 0, timer, cancelled = false;
      function check() {
        if (cancelled) return;
        attempts++;
        api.getOrderStatus(id).then(function (state) {
          if (cancelled) return;
          if (state.status === "CREATED" || state.status === "FAILED") return update(state.status);
          if (attempts >= 8) return update("TIMEOUT");
          timer = setTimeout(check, 2000);
        }).catch(function () {
          if (cancelled) return;
          if (attempts >= 8) return update("UNKNOWN");
          timer = setTimeout(check, 2000);
        });
      }
      timer = setTimeout(check, 1000);
      return function () { cancelled = true; clearTimeout(timer); };
    },

    orderStatusText: function (code) {
      return { UNPAID: "未支付", MOCK_SETTLED: "已模拟结算", CREATED: "落单成功（未支付）", FAILED: "处理失败",
        ACCEPTED: "已受理", TIMEOUT: "已受理，暂未确认落单", UNKNOWN: "暂无法确认处理状态" }[code] || "未知";
    },

    tokens: function (value) {
      if (typeof value !== "string" && !Number.isSafeInteger(value)) return "--";
      var text = String(value);
      if (!/^[+-]?\d+$/.test(text)) return "--";
      return text.replace(/\B(?=(\d{3})+$)/g, ",");
    },
    /**
     * 读取 URL 查询参数。
     * 必须用 decodeURIComponent：守卫跳转时是 encodeURIComponent(pathname + search)，
     * 而 decodeURI 不会还原 %2F、%3F，会导致 redirect 失效。
     */
    param: function (name) {
      var reg = new RegExp("(^|&)" + name + "=([^&]*)(&|$)", "i");
      var match = window.location.search.substr(1).match(reg);
      if (!match) return "";
      try {
        return decodeURIComponent(match[2]);
      } catch (e) {
        return match[2];
      }
    },

    /** 分 → ¥0.00 */
    money: function (cents) {
      if (cents === null || cents === undefined || cents === "") return "--";
      var n = Number(cents);
      if (isNaN(n)) return "--";
      return "¥" + (n / 100).toFixed(2);
    },

    /** 分 → 数字（不带符号），用于大字号展示 */
    amount: function (cents) {
      if (cents === null || cents === undefined || cents === "") return "--";
      var n = Number(cents);
      if (isNaN(n)) return "--";
      return (n / 100).toFixed(2);
    },

    /** ISO / 时间戳 → YYYY-MM-DD HH:mm */
    date: function (value) {
      if (!value) return "--";
      var d = new Date(value);
      if (isNaN(d.getTime())) return String(value);
      function p(n) {
        return n < 10 ? "0" + n : "" + n;
      }
      return (
        d.getFullYear() +
        "-" +
        p(d.getMonth() + 1) +
        "-" +
        p(d.getDate()) +
        " " +
        p(d.getHours()) +
        ":" +
        p(d.getMinutes())
      );
    },

    /** 毫秒 → 倒计时文本 */
    countdown: function (ms) {
      if (!ms || ms < 0) ms = 0;
      var total = Math.floor(ms / 1000);
      var day = Math.floor(total / 86400);
      var hour = Math.floor((total % 86400) / 3600);
      var minute = Math.floor((total % 3600) / 60);
      var second = total % 60;
      function p(n) {
        return n < 10 ? "0" + n : "" + n;
      }
      var clock = p(hour) + ":" + p(minute) + ":" + p(second);
      return day > 0 ? day + " 天 " + clock : clock;
    },

    /** 把 rules 中的换行/转义换行拆成数组 */
    splitRules: function (rules) {
      if (!rules) return [];
      return String(rules)
        .split(/\\n|\n|\r\n/)
        .map(function (s) {
          return s.trim();
        })
        .filter(Boolean);
    },

    /** 手机号脱敏 */
    maskPhone: function (phone) {
      if (!phone || phone.length !== 11) return phone || "--";
      return phone.slice(0, 3) + "****" + phone.slice(7);
    },

    /** 抢购成功后记录到本地会话，供订单页展示（服务端订单查询未接入） */
    LAST_ORDER_KEY: "th:lastOrder",

    saveLastOrder: function (order) {
      try {
        sessionStorage.setItem(util.LAST_ORDER_KEY, JSON.stringify(order));
      } catch (e) {
        /* 忽略隐私模式写入失败 */
      }
    },

    readLastOrder: function () {
      try {
        var raw = sessionStorage.getItem(util.LAST_ORDER_KEY);
        return raw ? JSON.parse(raw) : null;
      } catch (e) {
        return null;
      }
    },

    clearLastOrder: function () {
      sessionStorage.removeItem(util.LAST_ORDER_KEY);
    }
  };

  window.TokenHubApi = api;
  window.TokenHubUtil = util;
})(window);
