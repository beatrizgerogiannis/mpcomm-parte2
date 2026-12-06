# Peer: orchestration only (registration, start signal, round loop, log). The reliable FIFO
# multicast between the peers (UDP, ACK, retransmission, hold-back) is in multicast.py.
# This process applies each delivered command to its bank and sends the C2 report.
from constMP import * #-
import os
import random
import threading
import time
import xmlrpc.client
from xmlrpc.server import SimpleXMLRPCServer
from multicast import ReliableFifoMulticast, ROUND_TIMEOUT
from netconfig import get_public_ip
import workload    # commands this peer sends in a round (C3)
from bank import Bank

# C3. random is the ordinary load; tanenbaum is the fixed deposit/interest interleaving.
WORKLOAD = os.environ.get('WORKLOAD', 'random')
SEED = int(os.environ.get('SEED', '1'))

PEERS = []
myIpAddr = None

# Replica of the round being delivered. onDeliver runs in the receiver thread, in FIFO
# order per sender, including commands that were waiting in the hold-back. The replica
# is swapped before start_round; a delivery of the previous round that arrives in that
# gap is ignored, so it cannot change the new replica.
class ReplicaRound:
  def __init__(self):
    self.bank = Bank()
    self.results = []

class App:
  def __init__(self):
    self.roundNumber = None
    self.replica = ReplicaRound()

app = App()
appLock = threading.Lock()

# Called by the delivery layer for every message, in FIFO order per sender
def onDeliver(sender, seq, payload):
  with appLock:
    current = mcast.currentRound
    if current is None or current.number != app.roundNumber:
      return
    result = app.replica.bank.apply(payload)
    app.replica.results.append((sender, seq, result))
  print('Message ' + str(seq) + ' from process ' + str(sender) + ' ' + result)

mcast = ReliableFifoMulticast(N, onDeliver)

class ReusableSimpleXMLRPCServer(SimpleXMLRPCServer):
  # The port can be bound again right after a restart, as with the old TCP server.
  allow_reuse_address = True

class PeerService:
  def __init__(self):
    self.myself = None
    self.nMsgs = None

  def start(self, peerNumber, nMsgs):
    self.myself = int(peerNumber)
    self.nMsgs = int(nMsgs)
    # Leave the group before acknowledging termination. startPeers waits for
    # this reply, and only then does the comparison server stop the group manager.
    if self.nMsgs == 0:
      unregisterFromGroupManager()
    return 'Peer process ' + str(self.myself) + ' started.'

# Missing addresses must fail before any port is bound.
check_required('SERVER_ADDR', 'GROUPMNGR_ADDR')

# XML-RPC server for the comparison server's start signal. Peer messages stay on UDP.
peerServer = ReusableSimpleXMLRPCServer(
  ('0.0.0.0', PEER_TCP_PORT),
  allow_none=True,
  logRequests=False,
)
peerService = PeerService()
peerServer.register_instance(peerService)

def groupManagerProxy():
  # XML-RPC to the group manager. Messages between peers stay on UDP.
  return xmlrpc.client.ServerProxy(
    'http://%s:%s' % (GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT),
    allow_none=True)

def comparisonProxy():
  return xmlrpc.client.ServerProxy(
    'http://%s:%s' % (SERVER_ADDR, SERVER_PORT),
    allow_none=True)

# Register this peer with the group manager.
def registerWithGroupManager():
  global myIpAddr
  print ('Connecting to group manager: ', (GROUPMNGR_ADDR,GROUPMNGR_TCP_PORT))
  myIpAddr = get_public_ip()
  req = {'ipaddr': myIpAddr, 'port': PEER_UDP_PORT}
  print ('Registering with group manager: ', req)
  # Retry: the group manager may not be up yet (e.g., when started by Docker Compose).
  # A repeated register is safe: the server keeps a single entry per IP.
  for attempt in range(1, 21):
    try:
      groupManagerProxy().register(myIpAddr, PEER_UDP_PORT)
      break
    except (OSError, xmlrpc.client.Error) as e:
      print('Group manager not available (attempt ' + str(attempt) + '/20): ', e)
      if attempt == 20:
        raise
      time.sleep(0.5)

def unregisterFromGroupManager():
  if myIpAddr is None:
    return
  req = {'ipaddr': myIpAddr, 'port': PEER_UDP_PORT}
  print ('Unregistering from group manager: ', req)
  try:
    groupManagerProxy().unregister(myIpAddr, PEER_UDP_PORT)
  except (OSError, xmlrpc.client.Error) as e:
    print('Could not unregister from group manager: ', e)

def getListOfPeers():
  print ('Connecting to group manager: ', (GROUPMNGR_ADDR,GROUPMNGR_TCP_PORT))
  print ('Getting list of peers from group manager')
  PEERS = groupManagerProxy().list()
  print ('Got list of peers: ', PEERS)
  return PEERS

def sendLog(report):
  # C2 report. The comparison server still reads report["log"] for Metrics 1 and 2.
  print('Sending the replica report to the server for comparison...')
  comparisonProxy().submitLog(report)

# Function to wait for the start signal from the comparison server:
def waitToStart():
  # One start() call. The XML-RPC response is sent before this returns.
  peerServer.handle_request()
  return (peerService.myself, peerService.nMsgs)

# From here, code is executed when program starts:
# UDP port bound and receiver/retransmission threads started (they live for the whole process)
mcast.start()
registerWithGroupManager()
print('Handler started')

roundNumber = 0
while 1:
  print('Waiting for signal to start...')
  (myself, nMsgs) = waitToStart()
  print('I am up, and my ID is: ', str(myself))

  if nMsgs == 0:
    print('Terminating.')
    exit(0)

  roundNumber = roundNumber + 1
  print('Starting round ' + str(roundNumber))
  commands = workload.generate(SEED, roundNumber, myself, nMsgs, WORKLOAD)

  PEERS = getListOfPeers()

  # Swap the replica before the new round can deliver, then start it (handshakes to all peers).
  with appLock:
    app.replica = ReplicaRound()
    app.roundNumber = roundNumber

  # New round (messages of other rounds are no longer accepted) and handshakes to all peers
  mcast.start_round(roundNumber, myself, [(i, ip) for i, ip in enumerate(PEERS)])

  # Block until all handshakes were received (or timeout)
  timedOut = not mcast.wait_all_ready(ROUND_TIMEOUT)
  if not timedOut:
    print('Main Thread: Received all handshakes. Sending data messages.')

    # Send a sequence of data messages to all other processes
    for msgNumber in range(0, nMsgs):
      # Wait some random time between successive messages
      time.sleep(random.randrange(10,100)/1000)
      mcast.multicast(commands[msgNumber])

    # Tell all processes that I have no more messages to send (and how many I sent)
    mcast.end_round()

    # Wait until I received everything (or timeout), and everyone acknowledged everything I
    # sent (or timeout; wait_acked prints the pending sends on timeout)
    timedOut = not mcast.wait_complete(ROUND_TIMEOUT)
    if not timedOut:
      mcast.wait_acked(ROUND_TIMEOUT)

  if timedOut:
    # Do not hang: send the partial log so that the verification reports the loss
    print('ERROR: round ' + str(roundNumber) + ' timed out after ' + str(ROUND_TIMEOUT) + ' s: ' +
          mcast.describe_missing())

  logList = mcast.delivered_log()
  st = mcast.stats()
  print('Round ' + str(roundNumber) + ' finished: ' + str(len(logList)) + ' messages delivered, ' +
        str(st['retransmissions']) + ' retransmissions, ' + str(st['duplicates']) + ' duplicates discarded, ' +
        str(st['gaps']) + ' gaps detected, ' + str(st['held_back']) + ' held back')

  with appLock:
    results = [list(item) for item in app.replica.results]
    balances = {conta: str(valor) for conta, valor in app.replica.bank.balances().items()}
    digest = app.replica.bank.state_hash()

  # Write log file. check_logs.py still reads the (sender, seq) delivery order.
  logFile = open('logfile'+str(myself)+'.log', 'w')
  logFile.writelines(str(logList))
  logFile.close()

  sendLog({
    'peer': myself,
    'log': [[sender, seq] for (sender, seq) in logList],
    'results': results,
    'balances': balances,
    'hash': digest,
  })
