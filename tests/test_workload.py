import os
import sys
import unittest

# Allow importing workload.py from the repository root
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from workload import generate


def assert_c1(test, cmd):
	# C1: JSON object, integer amounts, account A or B, no extra fields
	test.assertIsInstance(cmd, dict)
	test.assertIn(cmd.get("op"), ("DEPOSITAR", "SACAR", "JUROS"))
	test.assertIn(cmd.get("conta"), ("A", "B"))
	if cmd["op"] == "JUROS":
		test.assertEqual(set(cmd), {"op", "conta", "bp"})
		test.assertIsInstance(cmd["bp"], int)
		test.assertNotIsInstance(cmd["bp"], bool)
	else:
		test.assertEqual(set(cmd), {"op", "conta", "valor"})
		test.assertIsInstance(cmd["valor"], int)
		test.assertNotIsInstance(cmd["valor"], bool)


class TestWorkload(unittest.TestCase):

	def test_same_input_same_output(self):
		first = generate(1, 2, 3, 30)
		again = generate(1, 2, 3, 30)
		self.assertEqual(first, again)
		generate(9, 9, 9, 30)
		self.assertEqual(first, generate(1, 2, 3, 30))
		self.assertEqual(first, generate(1, 2, 3, 30, "random"))

	def test_different_inputs_different_outputs(self):
		base = generate(1, 2, 3, 20)
		self.assertNotEqual(base, generate(2, 2, 3, 20))
		self.assertNotEqual(base, generate(1, 3, 3, 20))
		self.assertNotEqual(base, generate(1, 2, 4, 20))

	def test_proportions_n1000(self):
		n = 1000
		cmds = generate(1, 0, 0, n)
		self.assertEqual(len(cmds), n)
		ops = {"DEPOSITAR": 0, "SACAR": 0, "JUROS": 0}
		accounts = {"A": 0, "B": 0}
		for cmd in cmds:
			assert_c1(self, cmd)
			ops[cmd["op"]] += 1
			accounts[cmd["conta"]] += 1
			if cmd["op"] == "DEPOSITAR":
				self.assertGreaterEqual(cmd["valor"], 1000)
				self.assertLessEqual(cmd["valor"], 20000)
			elif cmd["op"] == "SACAR":
				self.assertGreaterEqual(cmd["valor"], 5000)
				self.assertLessEqual(cmd["valor"], 60000)
			else:
				self.assertGreaterEqual(cmd["bp"], 100)
				self.assertLessEqual(cmd["bp"], 500)
		self.assertGreaterEqual(ops["DEPOSITAR"], 400)
		self.assertLessEqual(ops["DEPOSITAR"], 600)
		self.assertGreaterEqual(ops["SACAR"], 150)
		self.assertLessEqual(ops["SACAR"], 350)
		self.assertGreaterEqual(ops["JUROS"], 150)
		self.assertLessEqual(ops["JUROS"], 350)
		self.assertGreaterEqual(accounts["A"], 350)
		self.assertLessEqual(accounts["A"], 650)
		self.assertEqual(accounts["A"] + accounts["B"], n)

	def test_valid_format(self):
		for cmd in generate(4, 5, 6, 50):
			assert_c1(self, cmd)
		for peer in (0, 1, 2, 7):
			for cmd in generate(4, 5, peer, 3, mode="tanenbaum"):
				assert_c1(self, cmd)

	def test_tanenbaum(self):
		n = 5
		deposit_a = [{"op": "DEPOSITAR", "conta": "A", "valor": 10000}] * n
		juros_a = [{"op": "JUROS", "conta": "A", "bp": 100}] * n
		deposit_b = [{"op": "DEPOSITAR", "conta": "B", "valor": 100}] * n
		self.assertEqual(generate(3, 1, 0, n, "tanenbaum"), deposit_a)
		self.assertEqual(generate(0, 0, 1, n, "tanenbaum"), juros_a)
		self.assertEqual(generate(8, 2, 2, n, "tanenbaum"), deposit_b)
		self.assertEqual(generate(8, 2, 9, n, "tanenbaum"), deposit_b)
		self.assertEqual(generate(1, 1, 0, n, "tanenbaum"), generate(99, 7, 0, n, "tanenbaum"))
		self.assertEqual(len(generate(1, 1, 4, 0, "tanenbaum")), 0)
