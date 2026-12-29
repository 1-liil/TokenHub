"""Create/reuse small local demo activities and place a single real order via Nginx :8088."""
import os
import time
from urllib.error import HTTPError
import tokenhub_v03_integration as t

t.DB='tokenhub_dev'
t.REDIS='tokenhub-dev-redis'
original=t.request
def via_demo(port,path,*args,**kwargs):
    if port!=8088: raise ValueError('Expected local demo Nginx')
    return original(port,'/api'+path,*args,**kwargs)
t.request=via_demo


def main():
    assert t.sql('SELECT DATABASE()')=='tokenhub_dev'
    assert t.request(8088,'/models?providerId=1&size=1')['data']['items'][0]['modelKey']=='demo-text-v1'
    admin,_=t.login(999,8088)
    buyer,_=t.login(984,8088)
    existing=t.request(8088,'/order/list',token=buyer)['data']['items']
    legacy=[row for row in existing if row.get('orderSource')=='LEGACY_VOUCHER']
    assert legacy and 'tokenCount' not in legacy[0], existing
    assert t.request(8088,'/order/'+legacy[0]['orderId'],token=buyer)['data']['orderSource']=='LEGACY_VOUCHER'
    rows=t.request(8088,'/activities?modelId=1')['data']; now=int(time.time())
    published=[]
    for title,price in [('文本模型体验活动 A（演示）',1250),('文本模型体验活动 B（演示）',1100)]:
        found=next((r for r in rows if r['title']==title and r['endEpoch']>now),None)
        if found: published.append(found['id']); continue
        data=dict(packageId=1,title=title,priceCents=price,stock=8,beginEpoch=now-30,endEpoch=now+86400*7)
        created=t.request(8088,'/activities',data,admin); assert created['success'],created
        aid=created['data']; result=t.request(8088,'/activities/{}/publish'.format(aid),token=admin,post=True)
        assert result['success'],result; published.append(aid)
    aid=published[0]
    try:
        t.request(8088,'/activities/{}/publish'.format(aid),token=buyer,post=True)
        raise AssertionError('Expected HTTP 403')
    except HTTPError as e: assert e.code==403
    row=next((r for r in existing if r.get('activityId')==aid),None)
    if row is None:
        r=t.request(8088,'/activities/{}/seckill'.format(aid),token=buyer,post=True);assert r['success'],r
        oid=r['data']; assert int(oid)>2**53 and isinstance(oid,str)
        t.wait(lambda:t.request(8088,'/order/'+oid+'/status',token=buyer)['data']['status'],'CREATED')
        row=t.request(8088,'/order/'+oid,token=buyer)['data']
    assert row['orderStatus']=='UNPAID' and row['tokenCount']==100000
    assert t.sql('SELECT stock FROM seckill_activity WHERE id='+str(aid))==t.redis('GET','token:stock:v1:'+str(aid))
    assert t.request(8088,'/user/logout',token=buyer,post=True)['success']
    t.note('8088 V0.5: catalog/login/limited purchase/status/logout; order',row['orderId'], 'UNPAID; activities',published,'legacy order retained',legacy[0]['orderId'])


if __name__=='__main__':main()
