(function (w) {
  'use strict';
  function get(url) { return w.axios.get(url).then(function (r) { return r.data; }); }
  function post(url) { return w.axios.post(url).then(function (r) { return r.data; }); }
  w.TokenCatalog = {
    providers: function () { return get('/providers'); },
    models: function (q, provider, page) {
      return get('/models?query=' + encodeURIComponent(q || '') + '&page=' + page + '&size=12' + (provider ? '&providerId=' + encodeURIComponent(provider) : ''));
    },
    model: function (id) { return get('/models/' + encodeURIComponent(id)); },
    packages: function (id) { return get('/packages?modelId=' + encodeURIComponent(id)); },
    activities: function (id) { return get('/activities' + (id ? '?modelId=' + encodeURIComponent(id) : '')); },
    reserve: function (id) { return post('/activities/' + encodeURIComponent(id) + '/seckill').then(function (orderId) {
      if (typeof orderId !== 'string' || !/^[1-9]\d*$/.test(orderId)) throw new Error('无法确认受理编号');
      return orderId;
    }); }
  };
  w.TokenActivityMixin = {
    data: function () { return { now: Date.now(), skew: 0, receipt: null, reserving: false }; },
    mounted: function () {
      var vm = this;
      this.now = Date.now() + this.skew;
      this.clock = setInterval(function () { vm.now = Date.now() + vm.skew; }, 1000);
    },
    beforeDestroy: function () { clearInterval(this.clock); if (this.stopWatch) this.stopWatch(); },
    methods: {
      money: w.TokenHubUtil.money, stateLabel: w.TokenHubUtil.orderStatusText,
      /** 活动列表拉回后调用：用后端 serverNow 校准浏览器时钟偏差 */
      syncClock: function (rows) {
        this.skew = w.TokenHubUtil.clockSkew(rows);
        this.now = Date.now() + this.skew;
      },
      activityState: function (row) { return w.TokenHubUtil.activityState(row, this.now); },
      activityLabel: function (row) { return w.TokenHubUtil.activityText(this.activityState(row)); },
      /** 可抢购 <=> 状态为 running；库存、时间、下架全部由 activityState 统一裁决 */
      canOrder: function (row) { return !this.reserving && this.activityState(row) === 'running'; },
      buy: function (row) {
        if(!this.canOrder(row))return;
        var vm=this; this.reserving=true;
        w.TokenCatalog.reserve(row.id).then(function(id){
          if(vm.stopWatch)vm.stopWatch();
          vm.receipt={id:id,status:'ACCEPTED'};
          w.TokenHubUtil.saveLastOrder(vm.receipt);
          vm.stopWatch=w.TokenHubUtil.watchOrder(id,function(status){vm.receipt.status=status;});
          return vm.reloadActivities();
        }).catch(function(e){vm.$message.error(e.message || String(e));})
          .then(function(){vm.reserving=false;});
      }
    }
  };
})(window);
