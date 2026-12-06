import hashlib
import json
import os
import sys
import unittest

# Allow importing bank.py from the repository root
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from bank import Bank, ACCOUNTS, INITIAL_BALANCE


def dep(conta, valor):
	return {"op": "DEPOSITAR", "conta": conta, "valor": valor}


def saq(conta, valor):
	return {"op": "SACAR", "conta": conta, "valor": valor}


def jur(conta, bp):
	return {"op": "JUROS", "conta": conta, "bp": bp}


def run(cmds):
	bank = Bank()
	results = [bank.apply(c) for c in cmds]
	return bank, results


class TestInitialState(unittest.TestCase):
	def test_initial_balances(self):
		self.assertEqual(ACCOUNTS, ("A", "B"))
		self.assertEqual(INITIAL_BALANCE, 100000)
		self.assertEqual(Bank().balances(), {"A": 100000, "B": 100000})

	def test_reset(self):
		bank = Bank()
		bank.apply(dep("A", 500))
		bank.apply(saq("B", 1000))
		bank.reset()
		self.assertEqual(bank.balances(), {"A": 100000, "B": 100000})
		self.assertEqual(bank.state_hash(), Bank().state_hash())

	def test_balances_is_a_copy(self):
		bank = Bank()
		bank.balances()["A"] = 0
		self.assertEqual(bank.balances()["A"], 100000)


class TestOperations(unittest.TestCase):
	def test_deposit(self):
		bank, res = run([dep("A", 10000)])
		self.assertEqual(res, ["OK"])
		self.assertEqual(bank.balances(), {"A": 110000, "B": 100000})

	def test_withdraw_accepted(self):
		bank, res = run([saq("B", 30000)])
		self.assertEqual(res, ["OK"])
		self.assertEqual(bank.balances(), {"A": 100000, "B": 70000})

	def test_withdraw_whole_balance(self):
		bank, res = run([saq("A", 100000)])
		self.assertEqual(res, ["OK"])
		self.assertEqual(bank.balances()["A"], 0)

	def test_withdraw_refused_keeps_balance(self):
		bank, res = run([saq("A", 100001)])
		self.assertEqual(res, ["RECUSADO"])
		self.assertEqual(bank.balances(), {"A": 100000, "B": 100000})

	def test_interest_rounds_down(self):
		# 100001 * 100 // 10000 = 1000 (1000.01 truncated)
		bank, res = run([dep("A", 1), jur("A", 100)])
		self.assertEqual(res, ["OK", "OK"])
		self.assertEqual(bank.balances()["A"], 101001)

	def test_interest_zero_bp(self):
		bank, res = run([jur("A", 0)])
		self.assertEqual(res, ["OK"])
		self.assertEqual(bank.balances()["A"], 100000)

	def test_balances_are_ints(self):
		bank, _ = run([dep("A", 1), jur("A", 333), jur("B", 499)])
		for saldo in bank.balances().values():
			self.assertIs(type(saldo), int)


class TestInvalid(unittest.TestCase):
	CASES = {
		"none": None,
		"list": ["DEPOSITAR", "A", 100],
		"string": "DEPOSITAR A 100",
		"empty dict": {},
		"unknown op": {"op": "TRANSFERIR", "conta": "A", "valor": 100},
		"op missing": {"conta": "A", "valor": 100},
		"op not str": {"op": 1, "conta": "A", "valor": 100},
		"unknown account": dep("C", 100),
		"lowercase account": dep("a", 100),
		"account missing": {"op": "DEPOSITAR", "valor": 100},
		"account unhashable": {"op": "DEPOSITAR", "conta": ["A"], "valor": 100},
		"deposit valor missing": {"op": "DEPOSITAR", "conta": "A"},
		"deposit valor zero": dep("A", 0),
		"deposit valor negative": dep("A", -100),
		"deposit valor float": dep("A", 100.0),
		"deposit valor str": dep("A", "100"),
		"deposit valor bool": dep("A", True),
		"deposit valor none": dep("A", None),
		"withdraw valor missing": {"op": "SACAR", "conta": "A"},
		"withdraw valor zero": saq("A", 0),
		"withdraw valor negative": saq("A", -1),
		"withdraw valor float": saq("A", 10.5),
		"withdraw valor bool": saq("A", True),
		"interest bp missing": {"op": "JUROS", "conta": "A"},
		"interest bp negative": jur("A", -1),
		"interest bp float": jur("A", 1.0),
		"interest bp str": jur("A", "100"),
		"interest bp bool": jur("A", False),
		"interest with valor instead of bp": {"op": "JUROS", "conta": "A", "valor": 100},
		"deposit with bp instead of valor": {"op": "DEPOSITAR", "conta": "A", "bp": 100},
	}

	def test_each_invalid_case(self):
		for name, cmd in self.CASES.items():
			with self.subTest(name):
				bank = Bank()
				before = bank.state_hash()
				self.assertEqual(bank.apply(cmd), "INVALIDO")
				self.assertEqual(bank.state_hash(), before)

	def test_never_raises_on_weird_dict(self):
		class Weird(dict):
			def get(self, *args):
				raise RuntimeError("boom")
		self.assertEqual(Bank().apply(Weird()), "INVALIDO")


class TestHash(unittest.TestCase):
	def test_hash_format_c2(self):
		bank, _ = run([dep("A", 2010), saq("B", 5000)])
		expected = hashlib.sha256(json.dumps(
			{"A": 102010, "B": 95000}, sort_keys=True, separators=(',', ':')
		).encode()).hexdigest()
		self.assertEqual(bank.state_hash(), expected)

	def test_equal_states_equal_hash(self):
		b1, _ = run([dep("A", 500), saq("A", 500)])
		b2 = Bank()
		self.assertEqual(b1.balances(), b2.balances())
		self.assertEqual(b1.state_hash(), b2.state_hash())

	def test_different_states_different_hash(self):
		b1, _ = run([dep("A", 1)])
		b2, _ = run([dep("B", 1)])
		self.assertNotEqual(b1.state_hash(), b2.state_hash())

	def test_invalid_and_refused_do_not_change_hash(self):
		b1, _ = run([dep("A", 100)])
		b2, res = run([dep("A", 100), saq("A", 10**9), dep("Z", 5)])
		self.assertEqual(res, ["OK", "RECUSADO", "INVALIDO"])
		self.assertEqual(b1.state_hash(), b2.state_hash())


class TestOrder(unittest.TestCase):
	def test_tanenbaum_order_matters(self):
		# Deposit then interest: (100000 + 10000) * 1.01 = 111100
		b1, r1 = run([dep("A", 10000), jur("A", 100)])
		# Interest then deposit: 100000 * 1.01 + 10000 = 111000
		b2, r2 = run([jur("A", 100), dep("A", 10000)])
		self.assertEqual(r1, ["OK", "OK"])
		self.assertEqual(r2, ["OK", "OK"])
		self.assertEqual(b1.balances()["A"], 111100)
		self.assertEqual(b2.balances()["A"], 111000)
		self.assertNotEqual(b1.state_hash(), b2.state_hash())

	def test_deposits_commute(self):
		b1, _ = run([dep("A", 10000), dep("A", 2500)])
		b2, _ = run([dep("A", 2500), dep("A", 10000)])
		self.assertEqual(b1.balances(), b2.balances())
		self.assertEqual(b1.state_hash(), b2.state_hash())

	def test_withdraw_order_changes_result(self):
		# Same commands, different order: one replica refuses, the other accepts.
		b1, r1 = run([saq("A", 100000), dep("A", 5000), saq("A", 5000)])
		b2, r2 = run([saq("A", 5000), saq("A", 100000), dep("A", 5000)])
		self.assertEqual(r1, ["OK", "OK", "OK"])
		self.assertEqual(r2, ["OK", "RECUSADO", "OK"])
		self.assertNotEqual(b1.state_hash(), b2.state_hash())


if __name__ == '__main__':
	unittest.main()
