import importlib
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

import constMP


class TestConstMP(unittest.TestCase):

	def setUp(self):
		self._env = dict(os.environ)

	def tearDown(self):
		os.environ.clear()
		os.environ.update(self._env)
		importlib.reload(constMP)

	def test_missing_addresses_do_not_break_import(self):
		os.environ.pop('SERVER_ADDR', None)
		os.environ.pop('GROUPMNGR_ADDR', None)
		os.environ.pop('N_PEERS', None)
		reloaded = importlib.reload(constMP)
		self.assertIsNone(reloaded.SERVER_ADDR)
		self.assertIsNone(reloaded.GROUPMNGR_ADDR)
		self.assertEqual(reloaded.N, 6)
		self.assertEqual(reloaded.SERVER_PORT, 5678)
		self.assertEqual(reloaded.PEER_TCP_PORT, 5679)
		self.assertEqual(reloaded.GROUPMNGR_TCP_PORT, 5680)
		self.assertEqual(reloaded.PEER_UDP_PORT, 6789)

	def test_check_required_names_the_missing_variable(self):
		os.environ.pop('SERVER_ADDR', None)
		os.environ['GROUPMNGR_ADDR'] = '10.1.0.2'
		reloaded = importlib.reload(constMP)
		with self.assertRaises(SystemExit) as caught:
			reloaded.check_required('SERVER_ADDR', 'GROUPMNGR_ADDR')
		self.assertIn('SERVER_ADDR', str(caught.exception))
		self.assertNotIn('GROUPMNGR_ADDR', str(caught.exception))

	def test_check_required_passes_when_both_are_set(self):
		os.environ['SERVER_ADDR'] = '10.1.0.1'
		os.environ['GROUPMNGR_ADDR'] = '10.1.0.2'
		reloaded = importlib.reload(constMP)
		reloaded.check_required('SERVER_ADDR', 'GROUPMNGR_ADDR')
		self.assertEqual(reloaded.SERVER_ADDR, '10.1.0.1')
		self.assertEqual(reloaded.GROUPMNGR_ADDR, '10.1.0.2')
