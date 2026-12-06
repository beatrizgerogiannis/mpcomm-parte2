import os
import sys
import threading
import unittest
import xmlrpc.client

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from comparisonServer import (
	ComparisonService,
	ReusableSimpleXMLRPCServer,
	compare_replicas,
	count_unordered_rounds,
	restore_log,
)


class TestRestoreLog(unittest.TestCase):

	def test_lists_from_xmlrpc_become_tuples(self):
		restored = restore_log([[0, 1], [2, 3]])
		self.assertEqual(restored, [(0, 1), (2, 3)])
		self.assertIsInstance(restored[0], tuple)


class TestSubmitLogRpc(unittest.TestCase):

	def test_large_log_arrives_whole(self):
		# N=6 and nMsgs=500 is 3000 messages, past the old recv(32768) limit.
		server = ReusableSimpleXMLRPCServer(
			('127.0.0.1', 0), allow_none=True, logRequests=False)
		service = ComparisonService()
		server.register_instance(service)
		thread = threading.Thread(target=server.handle_request, daemon=True)
		thread.start()
		url = 'http://127.0.0.1:%d' % server.server_address[1]
		proxy = xmlrpc.client.ServerProxy(url, allow_none=True)
		log = [(i % 6, i) for i in range(3000)]
		try:
			self.assertTrue(proxy.submitLog(log))
		finally:
			thread.join(timeout=5)
			server.server_close()
		self.assertFalse(thread.is_alive())
		self.assertEqual(len(service.logs), 1)
		self.assertEqual(len(service.logs[0]), 3000)
		self.assertEqual(service.logs[0][0], (0, 0))
		self.assertEqual(service.logs[0][-1], (5, 2999))
		self.assertIsInstance(service.logs[0][0], tuple)
		self.assertEqual(count_unordered_rounds([service.logs[0], list(service.logs[0])]), 0)

	def test_balance_above_2_31_arrives_as_string(self):
		# xmlrpc ints are 32-bit. A balance above 2^31 must travel as a string (C2).
		server = ReusableSimpleXMLRPCServer(
			('127.0.0.1', 0), allow_none=True, logRequests=False)
		service = ComparisonService()
		server.register_instance(service)
		thread = threading.Thread(target=server.handle_request, daemon=True)
		thread.start()
		url = 'http://127.0.0.1:%d' % server.server_address[1]
		proxy = xmlrpc.client.ServerProxy(url, allow_none=True)
		big = str(2 ** 31 + 1)
		report = {
			'peer': 3,
			'log': [[0, 0], [1, 0]],
			'results': [[0, 0, 'OK'], [1, 0, 'OK']],
			'balances': {'A': big, 'B': '100000'},
			'hash': 'big',
		}
		try:
			self.assertTrue(proxy.submitLog(report))
		finally:
			thread.join(timeout=5)
			server.server_close()
		self.assertFalse(thread.is_alive())
		self.assertEqual(len(service.reports), 1)
		self.assertIsInstance(service.reports[0]['balances']['A'], str)
		self.assertEqual(service.reports[0]['balances']['A'], big)
		self.assertEqual(service.logs[0], [(0, 0), (1, 0)])
		self.assertIsInstance(service.logs[0][0], tuple)
		out = compare_replicas(service.reports)
		self.assertEqual(out['groups'][0]['balances']['A'], 2 ** 31 + 1)
		self.assertTrue(out['consistent'])

	def test_legacy_list_still_feeds_metrics_1_and_2(self):
		service = ComparisonService()
		report = {
			'peer': 0,
			'log': [[0, 0], [1, 0], [0, 1], [1, 1]],
			'results': [[0, 0, 'OK'], [1, 0, 'OK'], [0, 1, 'OK'], [1, 1, 'OK']],
			'balances': {'A': '100000', 'B': '100000'},
			'hash': 'h',
		}
		legacy = [[0, 0], [1, 0], [0, 1], [1, 1]]
		self.assertTrue(service.submitLog(report))
		self.assertTrue(service.submitLog(legacy))
		self.assertEqual(len(service.reports), 1)
		self.assertEqual(service.logs[0], [(0, 0), (1, 0), (0, 1), (1, 1)])
		self.assertEqual(service.logs[1], service.logs[0])
		self.assertIsInstance(service.logs[1][0], tuple)
		self.assertEqual(count_unordered_rounds(service.logs), 0)


if __name__ == '__main__':
	unittest.main()
