import os
import sys


def _text(name):
  # Missing or blank becomes None. Import must succeed either way: the tests
  # load this module with the variables unset.
  raw = os.environ.get(name)
  if raw is None:
    return None
  raw = raw.strip()
  return raw or None


def _integer(name, default):
  raw = os.environ.get(name)
  if raw is None or raw.strip() == '':
    return default
  return int(raw)


PEER_UDP_PORT = _integer('PEER_UDP_PORT', 6789)
PEER_TCP_PORT = _integer('PEER_TCP_PORT', 5679)
N = _integer('N_PEERS', 6)
SERVER_ADDR = _text('SERVER_ADDR')
SERVER_PORT = _integer('SERVER_PORT', 5678)
GROUPMNGR_ADDR = _text('GROUPMNGR_ADDR')
GROUPMNGR_TCP_PORT = _integer('GROUPMNGR_TCP_PORT', 5680)


def check_required(*names):
  # Call at program start, not at import. A missing address is a configuration
  # error, not a reason for the module to fail to load.
  missing = [name for name in names if globals().get(name) in (None, '')]
  if missing:
    sys.exit('ERROR: required environment variable(s) not set: ' + ', '.join(missing) +
             '. No address is built into the program.')
