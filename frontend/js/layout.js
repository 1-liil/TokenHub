/* ==========================================================================
   TokenHub 公共布局
   依赖：vue.js、element.js、common.js、api.js
   提供：th-sidebar / th-topbar / th-empty / th-notice 四个全局组件
        TokenHub.guard() 登录守卫
   ========================================================================== */
(function (window) {
  "use strict";

  if (!window.Vue) {
    console.error("[TokenHub] Vue 未加载，请先引入 js/vue.js");
    return;
  }

  var NAV = [
    { key: "dashboard", label: "控制台", icon: "el-icon-s-home", href: "/index.html" },
    { key: "models", label: "模型广场", icon: "el-icon-menu", href: "/models.html" },
    { key: "seckill", label: "限量抢购", icon: "el-icon-s-flag", href: "/seckill.html" },
    { key: "orders", label: "订单管理", icon: "el-icon-s-order", href: "/orders.html" },
    { key: "account", label: "额度账户", icon: "el-icon-s-finance", href: "/account.html" },
    { key: "admin-activities", label: "活动管理", icon: "el-icon-s-tools", href: "/admin-activities.html", admin: true },
    { key: "profile", label: "个人中心", icon: "el-icon-user-solid", href: "/profile.html" }
  ];

  var DEFAULT_AVATAR = "/imgs/icons/default-icon.png";

  /* 兜底守卫：layout.js 在页面脚本之前加载，未登录时先跳转，减少页面闪现 */
  (function () {
    if (/\/login\.html$/.test(window.location.pathname)) return;
    if (sessionStorage.getItem("token")) return;
    var target = encodeURIComponent(window.location.pathname + window.location.search);
    window.location.replace("/login.html?redirect=" + target);
  })();

  /* ------------------------------ 左侧导航 ------------------------------ */

  Vue.component("th-sidebar", {
    props: {
      active: { type: String, default: "" }
    },
    data: function () {
      return {
        nav: NAV,
        user: null,
        isAdmin: false
      };
    },
    computed: {
      avatar: function () {
        return (this.user && this.user.icon) || DEFAULT_AVATAR;
      },
      /** 管理员专属入口不渲染给普通用户，避免点进去吃 403 */
      items: function () {
        return this.isAdmin ? this.nav : this.nav.filter(function (item) {
          return !item.admin;
        });
      }
    },
    created: function () {
      var self = this;
      if (!window.TokenHubApi) return;
      window.TokenHubApi.getUser()
        .then(function (user) {
          self.user = user || null;
        })
        .catch(function () {
          // 侧栏用户信息失败不阻塞页面，页面自身会处理 401
        });
      window.TokenHubApi.adminSession()
        .then(function (data) {
          self.isAdmin = !!(data && data.isAdmin);
        })
        .catch(function () {
          // 403/401 表示不是管理员，保持入口隐藏
        });
    },
    methods: {
      go: function (item) {
        if (item.key === this.active) return;
        window.location.href = item.href;
      },
      goProfile: function () {
        if (this.active === "profile") return;
        window.location.href = "/profile.html";
      }
    },
    template: [
      '<div class="th-sidebar">',
      '  <div class="th-brand">',
      '    <div class="th-brand__logo">TH</div>',
      '    <div class="th-brand__text">',
      '      <div class="th-brand__name">TokenHub</div>',
      '      <div class="th-brand__desc">AI Model API Platform</div>',
      "    </div>",
      "  </div>",
      '  <div class="th-nav">',
      '    <div class="th-nav__label">工作台</div>',
      '    <div v-for="item in items"',
      '         :key="item.key"',
      '         class="th-nav__item"',
      '         :class="{ \'is-active\': item.key === active }"',
      '         @click="go(item)">',
      '      <i :class="item.icon"></i>',
      "      <span>{{ item.label }}</span>",
      "    </div>",
      "  </div>",
      '  <div class="th-sidebar__foot" @click="goProfile">',
      '    <img class="th-avatar" :src="avatar" alt="">',
      '    <div class="th-user">',
      '      <div class="th-user__name">{{ user ? user.nickName : "未登录" }}</div>',
      '      <div class="th-user__id">ID: {{ user ? user.id : "--" }}</div>',
      "    </div>",
      "  </div>",
      "</div>"
    ].join("")
  });

  /* ------------------------------ 顶部栏 ------------------------------ */

  Vue.component("th-topbar", {
    props: {
      title: { type: String, default: "" },
      desc: { type: String, default: "" }
    },
    template: [
      '<div class="th-topbar">',
      "  <div>",
      '    <div class="th-topbar__title">{{ title }}</div>',
      '    <div class="th-topbar__desc" v-if="desc">{{ desc }}</div>',
      "  </div>",
      '  <div class="th-topbar__right"><slot></slot></div>',
      "</div>"
    ].join("")
  });

  /* ------------------------------ 空状态 ------------------------------ */

  Vue.component("th-empty", {
    props: {
      icon: { type: String, default: "el-icon-folder-opened" },
      title: { type: String, default: "暂无数据" },
      desc: { type: String, default: "" }
    },
    template: [
      '<div class="th-empty">',
      '  <i :class="icon"></i>',
      '  <div class="th-empty__title">{{ title }}</div>',
      '  <div class="th-empty__desc" v-if="desc">{{ desc }}</div>',
      '  <div class="th-empty__action" v-if="$slots.default"><slot></slot></div>',
      "</div>"
    ].join("")
  });

  /* ---------------------------- 数据说明条 ---------------------------- */

  Vue.component("th-notice", {
    template: [
      '<div class="th-notice">',
      '  <i class="el-icon-info"></i>',
      "  <div><slot></slot></div>",
      "</div>"
    ].join("")
  });

  /* ------------------------------ 登录守卫 ------------------------------ */

  var TokenHub = {
    nav: NAV,
    defaultAvatar: DEFAULT_AVATAR,

    /** 未登录时跳转登录页并返回 false，页面应在 created 首行调用 */
    guard: function () {
      var token = sessionStorage.getItem("token");
      if (token) return true;
      var redirect = encodeURIComponent(
        window.location.pathname + window.location.search
      );
      window.location.replace("/login.html?redirect=" + redirect);
      return false;
    },

    /** 读取 URL 参数：统一委托给 api.js 的 TokenHubUtil，避免多份实现 */
    param: function (name) {
      if (window.TokenHubUtil) return window.TokenHubUtil.param(name);
      var reg = new RegExp("(^|&)" + name + "=([^&]*)(&|$)", "i");
      var match = window.location.search.substr(1).match(reg);
      if (!match) return "";
      try {
        return decodeURIComponent(match[2]);
      } catch (e) {
        return match[2];
      }
    },

    /** 页面级错误提示：未接入接口不弹错误，交由页面渲染空状态 */
    toast: function (vm, err) {
      if (err && err.unimplemented) return;
      var msg = (err && err.message) || "请求失败";
      if (vm && vm.$message) vm.$message.error(msg);
    }
  };

  window.TokenHub = TokenHub;
})(window);
