# IP address that the peer registers with the group manager.
# get_public_ip() moved unchanged from peerCommunicatorUDP.py (#3), so that the peer does not
# import the socket module; #15 adds PEER_ADVERTISE_IP here.
import os
from socket import gethostbyname, gethostname

from requests import get


def get_public_ip():
  # PEER_IP_MODE=local: use the container/host IP instead of the public one (local runs)
  if os.environ.get('PEER_IP_MODE', 'public') == 'local':
    ipAddr = gethostbyname(gethostname())
    print('My local IP address is: {}'.format(ipAddr))
    return ipAddr
  ipAddr = get('https://api.ipify.org').content.decode('utf8')
  print('My public IP address is: {}'.format(ipAddr))
  return ipAddr
