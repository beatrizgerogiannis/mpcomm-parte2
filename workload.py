# Commands each peer sends in one round (C3). Pure logic, no sockets.
# Tested in tests/test_workload.py.

import random

ACCOUNTS = ("A", "B")


def generate(seed: int, rnd: int, peer_id: int, n: int, mode: str = "random") -> list[dict]:
  # tanenbaum: fixed commands, repeated n times. Peers other than 0 and 1
  # only touch account B, so they commute and do not change account A.
  if mode == "tanenbaum":
    if peer_id == 0:
      cmd = {"op": "DEPOSITAR", "conta": "A", "valor": 10000}
    elif peer_id == 1:
      cmd = {"op": "JUROS", "conta": "A", "bp": 100}
    else:
      cmd = {"op": "DEPOSITAR", "conta": "B", "valor": 100}
    return [dict(cmd) for _ in range(n)]

  rng = random.Random(f"{seed}-{rnd}-{peer_id}")
  cmds = []
  for _ in range(n):
    conta = rng.choice(ACCOUNTS)
    # 0,1 → DEPOSITAR (50%); 2 → SACAR (25%); 3 → JUROS (25%)
    roll = rng.randrange(4)
    if roll < 2:
      cmds.append({"op": "DEPOSITAR", "conta": conta, "valor": rng.randint(1000, 20000)})
    elif roll == 2:
      cmds.append({"op": "SACAR", "conta": conta, "valor": rng.randint(5000, 60000)})
    else:
      cmds.append({"op": "JUROS", "conta": conta, "bp": rng.randint(100, 500)})
  return cmds
