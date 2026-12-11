#coding: utf-8
# see https://github.com/rainx/pytdx/issues/38 IP寻优的简单办法
# by yutianst

import datetime
import time
from concurrent.futures import ThreadPoolExecutor

from pytdx.config.hosts import hq_hosts
from pytdx.hq import TdxHq_API
from pytdx.exhq import TdxExHq_API

stock_ip = [{'ip': '106.120.74.86', 'port': 7711, 'name': '北京行情主站1'},
 {'ip': '113.105.73.88', 'port': 7709, 'name': '深圳行情主站'},
 {'ip': '113.105.73.88', 'port': 7711, 'name': '深圳行情主站'},
 {'ip': '114.80.80.222', 'port': 7711, 'name': '上海行情主站'},
 {'ip': '117.184.140.156', 'port': 7711, 'name': '移动行情主站'},
 {'ip': '119.147.171.206', 'port': 443, 'name': '广州行情主站'},
 {'ip': '119.147.171.206', 'port': 80, 'name': '广州行情主站'},
 {'ip': '218.108.50.178', 'port': 7711, 'name': '杭州行情主站'},
 {'ip': '221.194.181.176', 'port': 7711, 'name': '北京行情主站2'},
 {'ip': '106.120.74.86', 'port': 7709},
 {'ip': '112.95.140.74', 'port': 7709},
 {'ip': '112.95.140.92', 'port': 7709},
 {'ip': '112.95.140.93', 'port': 7709},
 {'ip': '113.05.73.88', 'port': 7709},
 {'ip': '114.67.61.70', 'port': 7709},
 {'ip': '114.80.149.19', 'port': 7709},
 {'ip': '114.80.149.22', 'port': 7709},
 {'ip': '114.80.149.84', 'port': 7709},
 {'ip': '114.80.80.222', 'port': 7709},
 {'ip': '115.238.56.198', 'port': 7709},
 {'ip': '115.238.90.165', 'port': 7709},
 {'ip': '117.184.140.156', 'port': 7709},
 {'ip': '119.147.164.60', 'port': 7709},
 {'ip': '119.147.171.206', 'port': 7709},
 {'ip': '119.29.51.30', 'port': 7709},
 {'ip': '121.14.104.70', 'port': 7709},
 {'ip': '121.14.104.72', 'port': 7709},
 {'ip': '121.14.110.194', 'port': 7709},
 {'ip': '121.14.2.7', 'port': 7709},
 {'ip': '123.125.108.23', 'port': 7709},
 {'ip': '123.125.108.24', 'port': 7709},
 {'ip': '124.160.88.183', 'port': 7709},
 {'ip': '180.153.18.17', 'port': 7709},
 {'ip': '180.153.18.170', 'port': 7709},
 {'ip': '180.153.18.171', 'port': 7709},
 {'ip': '180.153.39.51', 'port': 7709},
 {'ip': '218.108.47.69', 'port': 7709},
 {'ip': '218.108.50.178', 'port': 7709},
 {'ip': '218.108.98.244', 'port': 7709},
 {'ip': '218.75.126.9', 'port': 7709},
 {'ip': '218.9.148.108', 'port': 7709},
 {'ip': '221.194.181.176', 'port': 7709},
 {'ip': '59.173.18.69', 'port': 7709},
 {'ip': '60.12.136.250', 'port': 7709},
 {'ip': '60.191.117.167', 'port': 7709},
 {'ip': '60.28.29.69', 'port': 7709},
 {'ip': '61.135.142.73', 'port': 7709},
 {'ip': '61.135.142.88', 'port': 7709},
 {'ip': '61.152.107.168', 'port': 7721},
 {'ip': '61.152.249.56', 'port': 7709},
 {'ip': '61.153.144.179', 'port': 7709},
 {'ip': '61.153.209.138', 'port': 7709},
 {'ip': '61.153.209.139', 'port': 7709},
 {'ip': 'hq.cjis.cn', 'port': 7709},
 {'ip': 'hq1.daton.com.cn', 'port': 7709},
 {'ip': 'jstdx.gtjas.com', 'port': 7709},
 {'ip': 'shtdx.gtjas.com', 'port': 7709},
 {'ip': 'sztdx.gtjas.com', 'port': 7709},
 {'ip': '113.105.142.162', 'port': 7721},
 {'ip': '23.129.245.199', 'port': 7721}]

future_ip = [{'ip': '106.14.95.149', 'port': 7727, 'name': '扩展市场上海双线'},
 {'ip': '112.74.214.43', 'port': 7727, 'name': '扩展市场深圳双线1'},
 {'ip': '119.147.86.171', 'port': 7727, 'name': '扩展市场深圳主站'},
 {'ip': '119.97.185.5', 'port': 7727, 'name': '扩展市场武汉主站1'},
 {'ip': '120.24.0.77', 'port': 7727, 'name': '扩展市场深圳双线2'},
 {'ip': '124.74.236.94', 'port': 7721},
 {'ip': '202.103.36.71', 'port': 443, 'name': '扩展市场武汉主站2'},
 {'ip': '47.92.127.181', 'port': 7727, 'name': '扩展市场北京主站'},
 {'ip': '59.175.238.38', 'port': 7727, 'name': '扩展市场武汉主站3'},
 {'ip': '61.152.107.141', 'port': 7727, 'name': '扩展市场上海主站1'},
 {'ip': '61.152.107.171', 'port': 7727, 'name': '扩展市场上海主站2'},
 {'ip': '119.147.86.171', 'port': 7721, 'name': '扩展市场深圳主站'},
 {'ip': '47.107.75.159', 'port': 7727, 'name': '扩展市场深圳双线3'}]

def ping(ip, port=7709, type_='stock'):
    api = TdxHq_API()
    apix = TdxExHq_API()
    __time1 = datetime.datetime.now()
    try:
        if type_ in ['stock']:
            with api.connect(ip, port, time_out=0.7):
                res = api.get_security_list(0, 1)
                #print(len(res))
                if res is not None:
                    if len(res) > 800:
                        print('GOOD RESPONSE {}'.format(ip))
                        return datetime.datetime.now() - __time1
                    else:
                        print('BAD RESPONSE {}'.format(ip))
                        return datetime.timedelta(9, 9, 0)
                else:

                    print('BAD RESPONSE {}'.format(ip))
                    return datetime.timedelta(9, 9, 0)
        elif type_ in ['future']:
            with apix.connect(ip, port, time_out=0.7):
                res = apix.get_instrument_count()
                if res is not None:
                    if res > 20000:
                        print('GOOD RESPONSE {}'.format(ip))
                        return datetime.datetime.now() - __time1
                    else:
                        print('️Bad FUTUREIP REPSONSE {}'.format(ip))
                        return datetime.timedelta(9, 9, 0)
                else:
                    print('️Bad FUTUREIP REPSONSE {}'.format(ip))
                    return datetime.timedelta(9, 9, 0)
    except Exception as e:
        if isinstance(e, TypeError):
            print(e)
            print('Tushare内置的pytdx版本和最新的pytdx 版本不同, 请重新安装pytdx以解决此问题')
            print('pip uninstall pytdx')
            print('pip install pytdx')

        else:
            print('BAD RESPONSE {}'.format(ip))
        return datetime.timedelta(9, 9, 0)



# 6 项健康探活, 必须全部返回非空数据才算节点可用
# 'bars'   -> api.get_security_bars(category, market, code, start, count)
# 'quotes' -> api.get_security_quotes(market, code)
PROBE_CHECKS = (
    ('bars', (9, 1, '600519', 0, 1)),    # 沪市日线
    ('bars', (9, 0, '000001', 0, 1)),    # 深市日线
    ('bars', (8, 1, '600519', 0, 10)),   # 沪市 1 分钟
    ('bars', (8, 0, '000001', 0, 10)),   # 深市 1 分钟
    ('quotes', (1, '600519')),           # 沪市五档
    ('quotes', (0, '000001')),           # 深市五档
)


def _normalize_host(item):
    """把 ('name', 'ip', port) 元组或 {'ip','port','name'} 字典统一成字典"""
    if isinstance(item, dict):
        return {
            'ip': item.get('ip'),
            'port': int(item.get('port')),
            'name': item.get('name'),
        }
    name, ip, port = item
    return {'ip': ip, 'port': int(port), 'name': name}


def _default_probe_hosts():
    """默认候选列表: 优先使用 pytdx.config.hosts.hq_hosts, 再与 stock_ip 去重合并"""
    candidates = []
    seen = set()
    for item in list(hq_hosts) + list(stock_ip):
        host = _normalize_host(item)
        key = (host['ip'], host['port'])
        if key in seen:
            continue
        seen.add(key)
        candidates.append(host)
    return candidates


def _has_data(res):
    if res is None:
        return False
    try:
        return len(res) > 0
    except TypeError:
        return True


def _probe_host(host, timeout=2.5):
    """探测单个节点, 6 项全部通过才返回结果, 否则返回 None"""
    started = time.time()
    api = TdxHq_API()
    try:
        with api.connect(host['ip'], host['port'], time_out=timeout):
            for kind, params in PROBE_CHECKS:
                if kind == 'bars':
                    res = api.get_security_bars(*params)
                else:
                    res = api.get_security_quotes(*params)
                if not _has_data(res):
                    return None
    except Exception:
        return None
    finally:
        try:
            api.disconnect()
        except Exception:
            pass

    return {
        'ip': host['ip'],
        'port': host['port'],
        'name': host.get('name'),
        'ms': int(round((time.time() - started) * 1000)),
    }


def probe_hq_hosts(hosts=None, timeout=2.5, max_workers=24, limit=None):
    """并发探测行情主站健康度

    并发检测「沪市日线 + 深市日线 + 沪市 1 分钟 + 深市 1 分钟 + 沪市五档 +
    深市五档」, 只有 6 项均返回非空数据的节点才算通过 (任一为空或抛异常的
    节点都会被淘汰)。

    Keyword Arguments:
        hosts {list} -- 候选节点, 元素为 ('name', 'ip', port) 或
                        {'ip','port','name'}; 默认使用 hq_hosts + stock_ip
        timeout {float} -- 单节点连接超时秒数 (default: {2.5})
        max_workers {int} -- 并发线程数 (default: {24})
        limit {int} -- 只探测前 limit 个候选节点 (default: {None})

    Returns:
        list -- 按总耗时升序的 [{'ip', 'port', 'name', 'ms'}, ...]
    """
    candidates = _default_probe_hosts() if hosts is None \
        else [_normalize_host(h) for h in hosts]
    if limit is not None:
        candidates = candidates[:limit]
    if not candidates:
        return []

    results = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(_probe_host, host, timeout)
                   for host in candidates]
        for future in futures:
            try:
                res = future.result()
            except Exception:
                continue
            if res is not None:
                results.append(res)

    results.sort(key=lambda x: x['ms'])
    return results


def select_best_ip(_type='stock'):
    """目前这里给的是单线程的选优, 如果需要多进程的选优/ 最优ip缓存 可以参考
    https://github.com/QUANTAXIS/QUANTAXIS/blob/master/QUANTAXIS/QAFetch/QATdx.py#L106

    _type 为 'stock' 时使用并发 6 项探活 probe_hq_hosts() 取最快可用节点,
    'future' 保持原有单线程 ping 逻辑。

    Keyword Arguments:
        _type {str} -- [description] (default: {'stock'})

    Returns:
        dict -- {'ip': ..., 'port': ..., 'name': ...}
    """
    if _type == 'stock':
        results = probe_hq_hosts()
        if not results:
            return {'ip': None, 'port': None, 'name': None}
        best = results[0]
        return {'ip': best['ip'], 'port': best['port'], 'name': best.get('name')}

    ip_list = future_ip

    data = [ping(x['ip'], x['port'], _type) for x in ip_list]
    results = []
    for i in range(len(data)):
        # 删除ping不通的数据
        if data[i] < datetime.timedelta(0, 9, 0):
            results.append((data[i], ip_list[i]))
    # 按照ping值从小大大排序
    results = [x[1] for x in sorted(results, key=lambda x: x[0])]
    
    return results[0]

if __name__ == '__main__':
    ip = select_best_ip('stock')
    print(ip)
    ip = select_best_ip('future')
    print(ip)