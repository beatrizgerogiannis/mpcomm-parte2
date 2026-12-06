# Replicated bank state (C1, C2). Pure logic: no sockets, no threads.
# Each peer keeps one Bank and applies the commands in the order they are
# delivered; the order is what makes replicas agree or diverge.
# Tested in tests/test_bank.py.

import hashlib
import json

ACCOUNTS = ("A", "B")
INITIAL_BALANCE = 100000  # cents (R$ 1.000,00)

OK = "OK"
RECUSADO = "RECUSADO"
INVALIDO = "INVALIDO"


def _is_int(value) -> bool:
  # bool is a subclass of int; True must not count as 1 cent.
  return isinstance(value, int) and not isinstance(value, bool)


class Bank:
  def __init__(self):
    self.reset()

  def reset(self) -> None:
    # State is zeroed at the start of every round.
    self._balances = {conta: INITIAL_BALANCE for conta in ACCOUNTS}

  def apply(self, cmd) -> str:
    # Returns "OK", "RECUSADO" or "INVALIDO". Never raises: a malformed
    # command from the network must not stop the replica.
    try:
      return self._apply(cmd)
    except Exception:
      return INVALIDO

  def _apply(self, cmd) -> str:
    if not isinstance(cmd, dict):
      return INVALIDO
    op = cmd.get("op")
    conta = cmd.get("conta")
    if not isinstance(conta, str) or conta not in self._balances:
      return INVALIDO

    if op == "DEPOSITAR":
      valor = cmd.get("valor")
      if not _is_int(valor) or valor <= 0:
        return INVALIDO
      self._balances[conta] += valor
      return OK

    if op == "SACAR":
      valor = cmd.get("valor")
      if not _is_int(valor) or valor <= 0:
        return INVALIDO
      if self._balances[conta] < valor:
        return RECUSADO
      self._balances[conta] -= valor
      return OK

    if op == "JUROS":
      bp = cmd.get("bp")
      if not _is_int(bp) or bp < 0:
        return INVALIDO
      saldo = self._balances[conta]
      # Integer arithmetic only (basis points: 100 = 1%), rounded down.
      self._balances[conta] = saldo + saldo * bp // 10000
      return OK

    return INVALIDO

  def balances(self) -> dict:
    # Copy, so callers cannot change the replica state.
    return dict(self._balances)

  def state_hash(self) -> str:
    data = json.dumps(self._balances, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(data.encode("utf-8")).hexdigest()
