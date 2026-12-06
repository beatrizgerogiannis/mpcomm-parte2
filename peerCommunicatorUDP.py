# Peer: orchestration only (registration, start signal, round loop, log). The reliable FIFO
# multicast between the peers (UDP, ACK, retransmission, hold-back) is in multicast.py.
from constMP import * #-
import random
import time
import xmlrpc.client
from xmlrpc.server import SimpleXMLRPCServer
from multicast import ReliableFifoMulticast, ROUND_TIMEOUT
from netconfig import get_public_ip

PEERS = []
myIpAddr = None

# Called by the delivery layer for every message, in FIFO order per sender
def onDeliver(sender, seq, payload):
  print('Message ' + str(seq) + ' from process ' + str(sender))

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

# Body moved unchanged from the end of the old MsgHandler.run()
def sendLog(logList):
  # The comparison server receives the log by RPC. The round logic above stays as on main.
  print('Sending the list of messages to the server for comparison...')
  comparisonProxy().submitLog(logList)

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

  PEERS = getListOfPeers()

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
      mcast.multicast({})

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

  # Write log file
  logFile = open('logfile'+str(myself)+'.log', 'w')
  logFile.writelines(str(logList))
  logFile.close()

  sendLog(logList)
