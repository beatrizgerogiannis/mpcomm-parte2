# IP address that the peer registers with the group manager.
# get_public_ip() lives here so the peer does not import the socket module (#3).
# PEER_ADVERTISE_IP, when set, is that address (#16).
import os
from socket import gethostbyname, gethostname

from requests import get


def get_public_ip():
  # PEER_ADVERTISE_IP, when set, is the address registered with the group manager.
  # Otherwise PEER_IP_MODE=local uses this host's name, and public asks ipify.
  advertised = os.environ.get('PEER_ADVERTISE_IP', '').strip()
  if advertised:
    print('My advertised IP address is: {}'.format(advertised))
    return advertised
  mode = os.environ.get('PEER_IP_MODE', 'public').strip() or 'public'
  if mode == 'local':
    ipAddr = gethostbyname(gethostname())
    print('My local IP address is: {}'.format(ipAddr))
    return ipAddr
  if mode != 'public':
    raise SystemExit('ERROR: PEER_IP_MODE must be public or local, got ' + mode)
  ipAddr = get('https://api.ipify.org').content.decode('utf8')
  print('My public IP address is: {}'.format(ipAddr))
  return ipAddr
