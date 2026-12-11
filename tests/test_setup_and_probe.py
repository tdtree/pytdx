# coding: utf-8
"""离线单测: SetupCmd3 跳过 + 6 项并发探活 + 最优节点选择

全部用例均不访问网络:
- setup() 用假命令类统计调用顺序;
- probe_hq_hosts() 用假 TdxHq_API 模拟 6 项探活结果与耗时;
- select_best_ip('stock') 用打桩的 probe_hq_hosts 验证返回值。
"""

import threading
import time
import unittest
from unittest import mock

import pytdx.hq as hq_module
import pytdx.util.best_ip as best_ip_module
from pytdx.config.hosts import hq_hosts
from pytdx.hq import TdxHq_API


class SetupHandshakeTest(unittest.TestCase):
    """TdxHq_API.setup() 只发 SetupCmd1 + SetupCmd2"""

    @staticmethod
    def _make_cmd(name, calls):
        class FakeCmd(object):
            def __init__(self, client, lock=None):
                self.client = client
                self.lock = lock

            def call_api(self):
                calls.append(name)
                return None

        return FakeCmd

    def _patched_setup(self, *args, **kwargs):
        calls = []
        with mock.patch.object(hq_module, 'SetupCmd1',
                               self._make_cmd('SetupCmd1', calls)), \
                mock.patch.object(hq_module, 'SetupCmd2',
                                  self._make_cmd('SetupCmd2', calls)), \
                mock.patch.object(hq_module, 'SetupCmd3',
                                  self._make_cmd('SetupCmd3', calls)):
            api = TdxHq_API(*args, **kwargs)
            api.setup()
        return calls

    def test_setup_skips_setup_cmd3(self):
        calls = self._patched_setup()
        self.assertEqual(calls, ['SetupCmd1', 'SetupCmd2'])
        self.assertNotIn('SetupCmd3', calls)

    def test_setup_keeps_base_client_kwargs_compatible(self):
        # 原有构造参数不能被破坏
        calls = self._patched_setup(multithread=True, heartbeat=False,
                                    auto_retry=True, raise_exception=False)
        self.assertEqual(calls, ['SetupCmd1', 'SetupCmd2'])

    def test_setup_can_opt_in_setup_cmd3(self):
        calls = []
        with mock.patch.object(hq_module, 'SetupCmd1',
                               self._make_cmd('SetupCmd1', calls)), \
                mock.patch.object(hq_module, 'SetupCmd2',
                                  self._make_cmd('SetupCmd2', calls)), \
                mock.patch.object(hq_module, 'SetupCmd3',
                                  self._make_cmd('SetupCmd3', calls)):
            api = TdxHq_API()
            api.setup(use_setup_cmd3=True)
        self.assertEqual(calls, ['SetupCmd1', 'SetupCmd2', 'SetupCmd3'])


class FakeHqApi(object):
    """按 ip 决定探活行为的假 TdxHq_API"""

    # ip -> {'delay': 秒, 'empty_on': (kind, key), 'none_on': (kind, key),
    #        'raise_on': (kind, key), 'connect_error': bool}
    behaviour = {}
    # ip -> 探活请求次数
    calls = {}
    _lock = threading.Lock()

    def __init__(self, *args, **kwargs):
        self.ip = None

    # --- 连接相关 ---
    def connect(self, ip, port, time_out=None):
        if self.behaviour.get(ip, {}).get('connect_error'):
            raise IOError('connect failed: %s' % ip)
        self.ip = ip
        with FakeHqApi._lock:
            FakeHqApi.calls.setdefault(ip, 0)
        return self

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False

    def disconnect(self):
        pass

    # --- 探活接口 ---
    def get_security_bars(self, category, market, code, start, count):
        return self._answer('bars', (category, market, code))

    def get_security_quotes(self, market, code):
        return self._answer('quotes', (market, code))

    def _answer(self, kind, key):
        with FakeHqApi._lock:
            FakeHqApi.calls[self.ip] = FakeHqApi.calls.get(self.ip, 0) + 1
        spec = FakeHqApi.behaviour.get(self.ip, {})
        time.sleep(spec.get('delay', 0))
        if spec.get('raise_on') == (kind, key):
            raise IOError('bad response from %s' % self.ip)
        if spec.get('empty_on') == (kind, key):
            return []
        if spec.get('none_on') == (kind, key):
            return None
        return [{'value': 1}]


class ProbeHqHostsTest(unittest.TestCase):
    """probe_hq_hosts 只保留 6 项全过的节点, 并按耗时升序返回"""

    HOSTS = [
        ('快节点', '1.1.1.1', 7709),
        ('中节点', '2.2.2.2', 7709),
        ('深市五档为空', '3.3.3.3', 7709),
        ('沪市1分钟抛异常', '4.4.4.4', 7709),
        ('深市日线返回None', '5.5.5.5', 7709),
        ('连不上', '6.6.6.6', 7709),
    ]

    def setUp(self):
        FakeHqApi.behaviour = {
            '1.1.1.1': {'delay': 0.01},
            '2.2.2.2': {'delay': 0.08},
            '3.3.3.3': {'delay': 0.01,
                        'empty_on': ('quotes', (0, '000001'))},
            '4.4.4.4': {'delay': 0.01,
                        'raise_on': ('bars', (8, 1, '600519'))},
            '5.5.5.5': {'delay': 0.01,
                        'none_on': ('bars', (9, 0, '000001'))},
            '6.6.6.6': {'connect_error': True},
        }
        FakeHqApi.calls = {}

    def _probe(self, **kwargs):
        kwargs.setdefault('hosts', self.HOSTS)
        kwargs.setdefault('timeout', 1.0)
        kwargs.setdefault('max_workers', 6)
        with mock.patch.object(best_ip_module, 'TdxHq_API', FakeHqApi):
            return best_ip_module.probe_hq_hosts(**kwargs)

    def test_only_six_of_six_passed_hosts_are_kept(self):
        results = self._probe()
        self.assertEqual([r['ip'] for r in results], ['1.1.1.1', '2.2.2.2'])

    def test_results_are_sorted_by_ms_ascending(self):
        results = self._probe()
        ms_list = [r['ms'] for r in results]
        self.assertEqual(ms_list, sorted(ms_list))
        # 慢节点（0.08s）的耗时应当明显大于快节点（0.01s）
        self.assertGreater(ms_list[1], ms_list[0])

    def test_result_shape(self):
        results = self._probe()
        self.assertEqual(sorted(results[0].keys()),
                         ['ip', 'ms', 'name', 'port'])
        self.assertEqual(results[0]['port'], 7709)
        self.assertEqual(results[0]['name'], '快节点')

    def test_all_six_checks_are_requested_for_passing_host(self):
        self._probe()
        self.assertEqual(FakeHqApi.calls['1.1.1.1'], 6)
        self.assertEqual(FakeHqApi.calls['2.2.2.2'], 6)

    def test_failing_hosts_are_eliminated_early(self):
        self._probe()
        # 沪市1分钟是第 3 项 -> 第 3 次请求即失败
        self.assertEqual(FakeHqApi.calls['4.4.4.4'], 3)
        # 深市日线是第 2 项 -> 第 2 次请求即失败
        self.assertEqual(FakeHqApi.calls['5.5.5.5'], 2)
        # 深市五档是最后一项 -> 6 项都请求过
        self.assertEqual(FakeHqApi.calls['3.3.3.3'], 6)
        # 连不上则一次业务请求都不会发
        self.assertNotIn('6.6.6.6', FakeHqApi.calls)

    def test_limit_only_probes_first_n_hosts(self):
        results = self._probe(limit=1)
        self.assertEqual([r['ip'] for r in results], ['1.1.1.1'])
        self.assertEqual(list(FakeHqApi.calls.keys()), ['1.1.1.1'])

    def test_accepts_dict_hosts(self):
        hosts = [{'ip': '1.1.1.1', 'port': 7709, 'name': '快节点'}]
        results = self._probe(hosts=hosts)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]['name'], '快节点')

    def test_empty_hosts_returns_empty_list(self):
        self.assertEqual(self._probe(hosts=[]), [])

    def test_default_hosts_prefer_hq_hosts_and_are_deduped(self):
        candidates = best_ip_module._default_probe_hosts()
        self.assertGreater(len(candidates), 0)
        # 默认候选列表以 hq_hosts 打头
        self.assertEqual(candidates[0]['ip'], hq_hosts[0][1])
        self.assertEqual(candidates[0]['port'], hq_hosts[0][2])
        self.assertEqual(candidates[0]['name'], hq_hosts[0][0])
        keys = [(c['ip'], c['port']) for c in candidates]
        self.assertEqual(len(keys), len(set(keys)))

    def test_default_hosts_cover_stock_ip(self):
        candidates = best_ip_module._default_probe_hosts()
        keys = set((c['ip'], c['port']) for c in candidates)
        for item in best_ip_module.stock_ip:
            self.assertIn((item['ip'], item['port']), keys)


class SelectBestIpTest(unittest.TestCase):
    """select_best_ip('stock') 返回 probe_hq_hosts 中最快的节点"""

    def test_returns_fastest_stock_host(self):
        probe_result = [
            {'ip': '1.1.1.1', 'port': 7709, 'name': '快节点', 'ms': 12},
            {'ip': '2.2.2.2', 'port': 7711, 'name': '慢节点', 'ms': 40},
        ]
        with mock.patch.object(best_ip_module, 'probe_hq_hosts',
                               return_value=probe_result) as mocked:
            best = best_ip_module.select_best_ip('stock')
        mocked.assert_called_once_with()
        self.assertEqual(best, {'ip': '1.1.1.1', 'port': 7709,
                                'name': '快节点'})

    def test_returns_empty_marker_when_no_host_available(self):
        with mock.patch.object(best_ip_module, 'probe_hq_hosts',
                               return_value=[]):
            best = best_ip_module.select_best_ip('stock')
        self.assertEqual(best, {'ip': None, 'port': None, 'name': None})


if __name__ == '__main__':
    unittest.main()
