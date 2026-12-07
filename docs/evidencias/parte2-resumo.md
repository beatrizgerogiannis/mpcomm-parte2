# Parte 2 — resumo das evidências locais

Todas as execuções abaixo saíram do commit `1297929` com a árvore limpa (o cabeçalho de cada arquivo diz `commit 1297929 clean`), em Docker Compose com 6 peers, `WORKLOAD_SEED=42` e `scripts/run_scenario.sh`. Em todas: código 0, Métrica 1 OK nos 6 peers em todas as rodadas, `check_logs.py` OK e nenhuma linha `ERROR`, `WARNING` ou `giving up`.

| Cenário | Arquivo | Rodadas × msgs | Métrica 2 (posições fora de ordem) | Métrica 3 |
|---|---|---|---|---|
| sem netem, `random` | [parte2-sem-netem.txt](parte2-sem-netem.txt) | 3 × 20 | 2, 4, 2 | 3 de 3 `CONSISTENT` |
| `delay 50ms 40ms loss 5%`, `random` | [parte2-netem.txt](parte2-netem.txt) | 3 × 20 | 120, 118, 118 | 3 de 3 `DIVERGENT` |
| `delay 50ms 40ms`, `tanenbaum` | [parte2-tanenbaum.txt](parte2-tanenbaum.txt) | 5 × 1 | 6 em todas | 4 de 5 `DIVERGENT` |
| `delay 20ms 10ms loss 10%`, `random` (critério da #12) | [parte2-ack-id.txt](parte2-ack-id.txt) | 2 × 20 | 120, 120 | 2 de 2 `DIVERGENT` |

**Sem netem.** A Métrica 2 marcou poucas posições fora de ordem, mas os saldos coincidiram nas três rodadas (`Balance diff: A=0 B=0`, 0 comandos com resultado diferente). Retransmissões: de 0 a 5 por peer e rodada; nenhuma lacuna nem mensagem retida.

**Atraso com perda.** As três rodadas divergiram:

| Rodada | Balance diff | Comandos com resultado diferente |
|---:|---|---:|
| 1 | `A=35930 B=13582` | 9 |
| 2 | `A=15134 B=33951` | 15 |
| 3 | `A=15330 B=25910` | 11 |

Por peer e rodada: de 6 a 17 retransmissões, de 1 a 10 duplicatas descartadas, de 9 a 18 lacunas e de 12 a 38 mensagens retidas na fila FIFO. Mesmo assim, cada log teve as 120 entregas sem violação de FIFO.

**Tanenbaum.** O peer 0 deposita R$ 100,00 em A e o peer 1 aplica 1% de juros em A. As rodadas 1, 2, 3 e 5 terminaram `DIVERGENT` com `Balance diff: A=100 B=0` e 0 comandos com resultado diferente: as duas operações devolvem `OK` em toda réplica, e só a ordem muda o saldo. A rodada 4 terminou `CONSISTENT`.

**ACK casado por ID (#12).** `AUTO_ROUNDS=20,20 scripts/run_scenario.sh "delay 20ms 10ms loss 10%"` saiu com código 0, de 16 a 35 retransmissões por peer e rodada, todas confirmadas (nenhum `giving up`), e 0 violações de FIFO nos seis logs.

**Nuvem (#17).** AWS, 3 peers (1 em us-west-2, 2 em us-east-1) e servidores em us-east-1, `PEER_IP_MODE=public`: Métrica 1 OK em todas as rodadas. `tanenbaum` 5 × 1: 5 de 5 `CONSISTENT`. `random` 2 × 20: 2 de 2 `DIVERGENT` (`A=94 B=1920` e `A=1913 B=0`), com a réplica de us-west-2 separada das duas de us-east-1. Saída em [parte2-nuvem.txt](parte2-nuvem.txt).
