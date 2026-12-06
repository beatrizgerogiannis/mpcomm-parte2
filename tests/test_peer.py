import json
import os
import sys
import unittest

# Allow importing peerCommunicatorUDP.py from the repository root
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

# Importing the peer binds no port and starts no thread (startup is in main())
from peerCommunicatorUDP import build_report, format_reais
from bank import Bank, ACCOUNTS, OK, RECUSADO


def dep(conta, valor):
	return {"op": "DEPOSITAR", "conta": conta, "valor": valor}


class TestBuildReport(unittest.TestCase):

	def setUp(self):
		# Same order of deliveries as a replica would see them: (sender, seq, cmd)
		self.bank = Bank()
		deliveries = [(0, 0, dep("A", 10000)),
					  (2, 0, {"op": "SACAR", "conta": "B", "valor": 500000}),
					  (1, 0, {"op": "JUROS", "conta": "A", "bp": 100})]
		self.log = []
		self.results = []
		for (s, k, cmd) in deliveries:
			self.log.append((s, k))
			self.results.append((s, k, self.bank.apply(cmd)))
		self.report = build_report(3, self.log, self.results, self.bank)

	def test_fields(self):
		self.assertEqual(set(self.report), {"peer", "log", "results", "balances", "hash"})
		self.assertEqual(self.report["peer"], 3)
		self.assertEqual(self.report["log"], [[0, 0], [2, 0], [1, 0]])
		self.assertEqual(self.report["results"], [[0, 0, OK], [2, 0, RECUSADO], [1, 0, OK]])

	def test_balances_are_strings(self):
		balances = self.report["balances"]
		self.assertEqual(set(balances), set(ACCOUNTS))
		for value in balances.values():
			self.assertIsInstance(value, str)
		# (100000 + 10000) + 1% = 111100; B unchanged (withdrawal refused)
		self.assertEqual(balances, {"A": "111100", "B": "100000"})
		self.assertEqual({c: int(v) for c, v in balances.items()}, self.bank.balances())

	def test_hash_matches_bank(self):
		self.assertEqual(self.report["hash"], self.bank.state_hash())

	def test_json_serializable(self):
		self.assertEqual(json.loads(json.dumps(self.report)), self.report)

	def test_same_commands_other_order_other_hash(self):
		# JUROS before DEPOSITAR: another final state, so another hash
		other = Bank()
		other.apply({"op": "JUROS", "conta": "A", "bp": 100})
		other.apply(dep("A", 10000))
		report = build_report(4, [], [], other)
		self.assertEqual(report["balances"]["A"], "111000")
		self.assertNotEqual(report["hash"], self.report["hash"])

	def test_report_is_a_copy(self):
		# Later deliveries must not change a report already built
		self.bank.apply(dep("B", 1))
		self.results.append((0, 1, OK))
		self.assertEqual(self.report["balances"]["B"], "100000")
		self.assertEqual(len(self.report["results"]), 3)


class TestFormatReais(unittest.TestCase):

	def test_values(self):
		self.assertEqual(format_reais(102010), "1.020,10")
		self.assertEqual(format_reais(100000), "1.000,00")
		self.assertEqual(format_reais(5), "0,05")
		self.assertEqual(format_reais(99999), "999,99")
		self.assertEqual(format_reais(123456789), "1.234.567,89")
		self.assertEqual(format_reais(-150), "-1,50")


if __name__ == '__main__':
	unittest.main()
