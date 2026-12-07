# MPComm — Parte 2: banco replicado sobre multicast FIFO

Trabalho de Sistemas Distribuídos (UFG). O ponto de partida é o MPComm do prof. Fábio ([professorfabio/MPComm](https://github.com/professorfabio/MPComm)) no estado final da Parte 1 (tag [`parte1-final`](https://github.com/beatrizgerogiannis/mpcomm-parte2/tree/parte1-final); resumo em [Base: Parte 1](#base-parte-1)).

Na Parte 1 as mensagens do multicast não tinham conteúdo: cada peer só registrava `(remetente, seq)`. Na Parte 2 elas carregam comandos bancários, e cada peer é uma réplica das mesmas contas. O objetivo é tornar visível e mensurável que entrega confiável com FIFO por remetente não basta para manter réplicas iguais: comandos de remetentes diferentes chegam em ordens diferentes e os saldos finais divergem. Ordem total e ordem causal, que consertariam isso, ficam para as Partes 3 e 4. Aqui a divergência é o resultado esperado.

Integrantes: Beatriz Gerogiannis, Geovanne e Matheus.

**Estado desta versão do texto.** Já estão no código: JSON no transporte (#2), camada de entrega `multicast.py` (#3), `bank.py` (#4), o peer como réplica do banco com envio do relatório C2 (#5), `workload.py` (#6), Métrica 3 (#7), configuração 100% por variáveis de ambiente (#15), scripts e guia de execução em máquinas diferentes (#16) e ACK casado por ID (#12). As evidências da divergência (#10) foram geradas no commit `1297929`, com a árvore limpa. Ficam como limitação, para a Parte 3: ID estável no GroupMngr (#8) e modo interativo que espera os N peers (#9).

## Aplicação: banco replicado

O sistema é uma **máquina de estados replicada**. Em cada rodada todo peer começa do mesmo estado (contas `A` e `B` com R$ 1.000,00 cada, guardados em centavos: `100000`) e aplica os comandos que o multicast entrega, na ordem em que eles são entregues. `Bank.apply` é determinístico e só usa inteiros, então duas réplicas que aplicam a mesma sequência terminam com o mesmo saldo, inclusive em máquinas diferentes. Se a ordem muda, o saldo pode mudar.

Comandos (contrato C1). São o payload JSON da mensagem `DATA`, sempre com valores inteiros:

```
{"op": "DEPOSITAR", "conta": "A", "valor": 10000}   centavos: R$ 100,00
{"op": "SACAR",     "conta": "A", "valor": 50000}   RECUSADO se saldo < valor
{"op": "JUROS",     "conta": "A", "bp": 100}        pontos-base: 100 = 1%
```

- `JUROS` faz `saldo = saldo + saldo * bp // 10000`, com arredondamento para baixo.
- `Bank.apply(cmd)` devolve `OK`, `RECUSADO` ou `INVALIDO` e nunca lança exceção: um comando malformado vindo da rede não derruba a réplica.
- Consultar saldo é leitura local da réplica e não passa pelo multicast.
- O estado volta ao inicial a cada rodada.

Código em [bank.py](bank.py), testes em [tests/test_bank.py](tests/test_bank.py).

**DEPOSITAR e JUROS não comutam.** Os juros incidem sobre o saldo do momento, então importa se o depósito já entrou:

| Ordem de aplicação na conta A | Depois do 1º | Depois do 2º |
|---|---:|---:|
| `DEPOSITAR 10000`, depois `JUROS 100` | 1.100,00 | **1.111,00** |
| `JUROS 100`, depois `DEPOSITAR 10000` | 1.010,00 | **1.110,00** |

Um real de diferença já basta para o `hash` das duas réplicas sair diferente.

**A ordem de dois SACAR muda a decisão.** Conta A com R$ 1.000,00, um peer pede `SACAR 60000` e outro `SACAR 50000`:

| Ordem | 1º saque | 2º saque | Saldo final |
|---|---|---|---:|
| 600,00 antes de 500,00 | OK (sobram 400,00) | RECUSADO | 400,00 |
| 500,00 antes de 600,00 | OK (sobram 500,00) | RECUSADO | 500,00 |

Muda o saldo e muda a resposta: o mesmo saque é aprovado numa réplica e recusado em outra. Por isso o relatório da réplica (C2) guarda o resultado de cada comando, não só os saldos. Dois `DEPOSITAR` comutam (é uma soma), e é por isso que a conta B termina igual em todas as réplicas no modo `tanenbaum`.

**Carga** ([workload.py](workload.py), contrato C3). `generate(seed, rodada, peer, n, mode)` devolve os `n` comandos que um peer envia na rodada:

- `random`: gerador `random.Random(f"{seed}-{rodada}-{peer}")`, reproduzível pelo `WORKLOAD_SEED`. 50% `DEPOSITAR` (R$ 10,00 a 200,00), 25% `SACAR` (R$ 50,00 a 600,00) e 25% `JUROS` (1% a 5%), na conta A ou B.
- `tanenbaum`: o exemplo de Tanenbaum e van Steen para ordem total (depósito e juros na mesma conta replicada). O peer 0 envia `DEPOSITAR A 10000`, o peer 1 `JUROS A 100` e os demais `DEPOSITAR B 100`, cada um repetido `n` vezes. Só os peers 0 e 1 mexem na conta A, então a divergência fica isolada nela.

## Arquitetura

Três processos, nas mesmas portas da Parte 1:

| Processo | Programa | Porta | Papel |
|---|---|---|---|
| GroupMngr | [GroupMngr.py](GroupMngr.py) | TCP 5680 | `register`, `list`, `unregister`, `stop` (XML-RPC) |
| comparisonServer | [comparisonServer.py](comparisonServer.py) | TCP 5678 | `start` em cada peer, recebe `submitLog`, calcula as métricas |
| peer (réplica) | [peerCommunicatorUDP.py](peerCommunicatorUDP.py) | TCP 5679 e UDP 6789 | uma réplica do banco e o multicast entre peers |

Dentro do peer, as camadas são estas (cada uma só conhece a de baixo):

```
  peerCommunicatorUDP.py   ORQUESTRAÇÃO   registro, start (RPC), rodada, relatório, logs
      │                                   (é o peer.py da arquitetura-alvo; o arquivo ainda
      │                                    tem o nome da Parte 1)
      ├─ bank.py           APLICAÇÃO      estado das contas, apply(cmd), state_hash()  [lógica pura]
      ├─ workload.py       APLICAÇÃO      comandos de cada peer por rodada             [lógica pura]
      │
      │        multicast(payload) ▼            ▲ on_deliver(sender, seq, payload)
      │
      └─ multicast.py      ENTREGA        ReliableFifoMulticast: ACK, retransmissão,
           │                              rodadas, hold-back FIFO, threads e sockets UDP
           ├─ reliability.py              seq, ACK, hold-back FIFO da Parte 1           [lógica pura]
           └─ transport.py TRANSPORTE     encode/decode JSON, validação, limite de 1024 B
                └─ netsim.py              perda e atraso simulados no envio (opcional)

  netconfig.py             IP que o peer registra no GroupMngr
```

**Interface de entrega.** A aplicação só fala com a camada de entrega por dois pontos:

- `multicast(payload: dict) -> seq`: envia o comando a todos os peers, inclusive ao próprio remetente;
- `on_deliver(sender: int, seq: int, payload: dict)`: callback chamado na thread receptora, na ordem de entrega (FIFO por remetente, depois do hold-back) e antes de a rodada ser marcada como completa. O peer aplica o comando no banco dentro desse callback.

Além desses dois pontos, o peer controla a rodada com `start_round`, `wait_all_ready`, `end_round`, `wait_complete` e `wait_acked`. O peer não importa `socket`, `reliability` nem `transport`, e `multicast.py` não importa `bank` nem `workload`. O próprio peer também recebe o seu comando pelo multicast e só o aplica quando ele é entregue, como os dos outros: não há atalho local que aplique antes.

**Por que isso prepara a Parte 3.** A aplicação depende só do contrato "chamo `multicast`, recebo `on_deliver` em alguma ordem". A Parte 3 pode trocar `ReliableFifoMulticast` por uma classe com a mesma interface e outra garantia de ordem, sem mexer em `bank.py`, `workload.py` nem no relatório, e repetir o mesmo experimento para comparar.

## Por que as réplicas divergem

**FIFO por remetente** garante: se um peer envia `m` e depois `m'`, toda réplica entrega `m` antes de `m'`. Não diz nada sobre uma mensagem de P0 e outra de P1. **Ordem total** garantiria que todas as réplicas entregam todas as mensagens na mesma ordem, e é isso que uma máquina de estados replicada precisa. A fila de hold-back da Parte 1 só ordena dentro de cada remetente, então cada réplica intercala os remetentes conforme a ordem em que as mensagens chegam.

Exemplo com dois remetentes e três réplicas (modo `tanenbaum`, uma mensagem por peer, conta A começando em 1.000,00):

```
          P0                          P1                          P2
   m0 = DEPOSITAR A 10000        m1 = JUROS A 100             (não envia)
            │                           │                           │
            ●  entrega m0 (local)       ●  entrega m1 (local)       │
            │  A = 1.100,00             │  A = 1.010,00             │
            │                           │                           │
            │                           ├─────────── m1 ───────────►●
            │                           │                           │  A = 1.010,00
            ├─────────── m0 ───────────►●                           │
            │                           │  A = 1.110,00             │
            ●◄────────── m1 ────────────┤                           │
            │  A = 1.111,00             │                           │
            ├─────────── m0 ────────────┼──────────────────────────►●
            │                           │                           │  A = 1.110,00
            ▼                           ▼                           ▼
     final 1.111,00              final 1.110,00              final 1.110,00
```

As três réplicas respeitam FIFO (cada remetente mandou uma mensagem só) e a Métrica 1 passa em todas. Mesmo assim P0 termina com outro saldo e outro `hash`. P2 concorda com P1 só porque `m1` chegou antes a ela; com outro atraso concordaria com P0.

**A própria mensagem chega primeiro.** O peer envia o próprio `DATA` para o próprio IP, pelo UDP, como para os outros. No Docker o kernel entrega esse pacote pela rota local, sem passar pela `eth0`, e o `NETEM` só age no que sai pela `eth0`. Então o comando do próprio peer chega sem o atraso do netem, e o dos outros chega depois dele. No modo `tanenbaum` isso empurra a réplica 0 para "depósito antes dos juros" (1.111,00) e a réplica 1 para "juros antes do depósito" (1.110,00), e as outras réplicas caem de um lado ou do outro conforme o jitter. Com o simulador em software ([netsim.py](netsim.py)) é diferente: `netsim.send` atrasa também o envio para si mesmo, e a diferença de ordem vem só do jitter.

Sem atraso e jitter, a rede do Docker local entrega quase tudo na ordem de envio e quase nada diverge. Por isso os cenários de divergência usam `NETEM` com atraso e jitter.

## Como medir

| Métrica | Onde | O que mede |
|---|---|---|
| 1. FIFO e perdas | `check_fifo_and_completeness` no comparisonServer; [tests/check_logs.py](tests/check_logs.py) | para cada remetente, a réplica entregou exatamente `0 .. nMsgs-1`, sem duplicata e em ordem crescente |
| 2. Ordem total (métrica antiga) | `count_unordered_rounds` no comparisonServer | quantas posições dos logs diferem do log do peer 0 |
| 3. Consistência das réplicas (#7) | `compare_replicas` no comparisonServer, a partir dos relatórios C2 | agrupa as réplicas pelo `hash`; por conta, a diferença de saldo entre os grupos (`max - min`); quantos `(remetente, seq)` tiveram resultado diferente entre as réplicas que os aplicaram. Imprime `CONSISTENT` ou `DIVERGENT` |

A Métrica 2 mede ordem, não estado. Duas réplicas podem ter ordens diferentes e o mesmo saldo (por exemplo, os depósitos em B do modo `tanenbaum`), então uma Métrica 2 alta não prova divergência. Isso só a Métrica 3 mostra. O resultado esperado desta parte é Métrica 1 OK e Métrica 3 `DIVERGENT` na mesma rodada. A divergência é esperada e sai como `DIVERGENT`, nunca como `ERROR` ou `WARNING`.

**Relatório da réplica (contrato C2).** Ao fim de cada rodada, cada peer monta:

```json
{"peer": 3,
 "log": [[0, 0], [2, 0], [0, 1]],
 "results": [[0, 0, "OK"], [2, 0, "RECUSADO"], [0, 1, "OK"]],
 "balances": {"A": "102010", "B": "95000"},
 "hash": "<sha256 hex>"}
```

- `log`: `(remetente, seq)` na ordem em que a réplica aplicou;
- `results`: o resultado de cada comando, na mesma ordem;
- `balances`: saldos em centavos, como string, porque o XML-RPC só tem inteiro de 32 bits;
- `hash`: `sha256(json.dumps({conta: saldo}, sort_keys=True, separators=(',', ':')))`, o mesmo em qualquer máquina para o mesmo estado.

O peer grava esse relatório em `logs/logfile<ID>-r<N>.json` (um arquivo por rodada), imprime `Replica <ID> round <N>: hash=<12 primeiros> A=<saldo> B=<saldo> recusados=<k>` e o envia ao comparisonServer com `submitLog(report)`. O comparisonServer tira do `log` do relatório a lista `(remetente, seq)` das Métricas 1 e 2 e, quando todos os peers da rodada mandaram relatório, calcula a Métrica 3 e imprime `=== Metric 3: Replica consistency ===`, `CONSISTENT` ou `DIVERGENT`, um grupo por `hash` com os saldos, `Balance diff: A=<centavos> B=<centavos>` e `Commands with different results: <k>`. O `submitLog` continua aceitando a lista antiga `[(remetente, seq), ...]`; nesse caso só as Métricas 1 e 2 são calculadas. O `logs/logfile<ID>.log` (lista `(remetente, seq)` da última rodada) continua existindo porque o `check_logs.py` o lê.

O `log` e os `results` do relatório só têm as entregas da rodada da réplica: o peer zera o banco antes de entrar numa rodada nova, e uma entrega atrasada da rodada anterior que chegue nesse intervalo é ignorada (linha `Message k from process s of round R ignored: replica is in round N`).

## Como rodar localmente

Precisa de Docker com Compose v2. O `python3` do host roda os testes e o `check_logs.py`, só com a biblioteca padrão.

Testes de unidade, sem rede e sem Docker:

```bash
python -m unittest discover tests
```

Modo automático: `AUTO_ROUNDS` é a lista de rodadas, com o número de mensagens por peer em cada uma.

```bash
rm -rf logs && mkdir logs
AUTO_ROUNDS=20 timeout 180 docker compose up --build --exit-code-from comparison
docker compose down
```

Cenários com [scripts/run_scenario.sh](scripts/run_scenario.sh). O primeiro argumento é o `NETEM`:

```bash
# confiabilidade e FIFO com perda e atraso
AUTO_ROUNDS=20,20 scripts/run_scenario.sh "delay 20ms 10ms loss 10%"

# divergência: exemplo do Tanenbaum, 5 rodadas de 1 mensagem por peer
WORKLOAD=tanenbaum AUTO_ROUNDS=1,1,1,1,1 scripts/run_scenario.sh "delay 50ms 40ms"
```

O script apaga e recria `logs/`, sobe o Compose, roda o `check_logs.py` e procura `ERROR` e `WARNING` nas saídas de todas as rodadas. Ele só sai com 0 se as três coisas passarem. No fim ele chama `docker compose down`, que apaga a saída dos contêineres, mas os relatórios ficam em `logs/`. Para ver o `hash` e os saldos de cada réplica, por rodada:

```bash
python3 - <<'EOF'
import glob, json, re
def chave(f):
    peer, rodada = map(int, re.search(r'logfile(\d+)-r(\d+)\.json$', f).groups())
    return (rodada, peer)
for f in sorted(glob.glob('logs/logfile*-r*.json'), key=chave):
    r = json.load(open(f))
    print(f, r['hash'][:12], r['balances'])
EOF
```

Modo interativo: `docker compose up --build -d groupmngr peer` e depois `docker compose run --rm --use-aliases comparison`. Digite o número de mensagens por peer em cada rodada e `0` para encerrar. Nesse modo o comparisonServer ainda não espera os N peers se registrarem (#9). Espere todos subirem antes de digitar.

Variáveis do experimento (repassadas pelo [docker-compose.yml](docker-compose.yml)):

| Variável | Padrão | Efeito |
|---|---|---|
| `AUTO_ROUNDS` | vazio (interativo) | rodadas automáticas, ex.: `20` ou `20,20` |
| `N_PEERS` | 6 | número de peers (réplicas) |
| `WORKLOAD` | `random` | `random` ou `tanenbaum`; outro valor faz o peer sair na partida com mensagem |
| `WORKLOAD_SEED` | 42 | semente do modo `random` (a mesma em todos os peers) |
| `NETEM` | vazio | parâmetros do `tc netem`, ex.: `"delay 50ms 40ms"`, `"loss 10%"` |
| `LOSS_RATE` | 0 | `netsim.py`: probabilidade de descartar cada envio (0 a 1) |
| `DELAY_MS`, `JITTER_MS` | 0, 0 | `netsim.py`: atraso fixo e variação uniforme de ± `JITTER_MS` |
| `RETRANS_TIMEOUT_MS`, `MAX_RETRIES`, `ROUND_TIMEOUT_S` | 200, 100, 120 | retransmissão, desistência e teto da rodada |

`NETEM` e `netsim` são dois jeitos de estragar a rede. Use um ou outro, não os dois juntos.

- **`NETEM`** age no kernel do contêiner, só no UDP com destino à porta 6789 (filtro `u32`), e não afeta ARP nem XML-RPC. Atinge `DATA`, `READY`, `END`, ACK e retransmissões, mas não a mensagem do peer para si mesmo. Um `NETEM` inválido faz o contêiner sair com erro.
- **`LOSS_RATE`/`DELAY_MS`/`JITTER_MS`** agem dentro do processo, em `netsim.send`. Valem para `DATA`, `READY`, `END` e retransmissões, inclusive para si mesmo, mas não para o ACK, que é enviado direto. Funcionam fora do Linux.

## Execução em máquinas diferentes

O sistema precisa rodar em máquinas separadas (nuvem), não só no Compose local. Por isso nenhum IP ou endereço pode ficar fixo no código, e nada pode depender do IP de origem de um pacote.

**Topologia.** O GroupMngr e o comparisonServer podem ficar na mesma máquina ou em máquinas separadas. Cada peer precisa de uma máquina, porque as portas do peer são as mesmas para todos (o multicast envia para `(ip, 6789)` e o `start` vai para `(ip, 5679)`) e porque o GroupMngr identifica o peer pelo IP: dois peers no mesmo IP viram uma entrada só. Com `AUTO_ROUNDS`, o comparisonServer espera até 60 s que os N peers se registrem no GroupMngr antes de chamar `start` em cada um; por isso os dois servidores podem subir primeiro e os peers depois. No modo interativo ele ainda não espera (#9): digite o número de mensagens só depois que todos os peers subirem.

**Scripts e guia (#16).** Fora do Compose, em uma máquina ou em várias, o passo a passo está em [docs/execucao-distribuida.md](docs/execucao-distribuida.md). [scripts/run_servers.sh](scripts/run_servers.sh) constrói a imagem `mpcomm-parte2` e sobe o GroupMngr e o comparisonServer com `docker run --network host`. [scripts/run_peer.sh](scripts/run_peer.sh) sobe um peer por máquina, também com `--network host` (a porta UDP 6789 é a do host). Os dois saem com `ERROR:` se faltar `SERVER_ADDR` ou `GROUPMNGR_ADDR`, e repassam `N_PEERS`, `WORKLOAD` e `WORKLOAD_SEED`, que precisam ser iguais em todas as máquinas. `NETEM` no peer funciona, mas com `--network host` altera a interface do host (`NETEM_IFACE`, padrão `eth0`), e o script avisa antes. Uma prova local com servidores e um peer na mesma máquina (`N_PEERS=1`, loopback) está em [docs/evidencias/parte2-host-network.txt](docs/evidencias/parte2-host-network.txt).

**Portas a liberar na entrada:**

| Máquina | Porta | Uso |
|---|---|---|
| comparisonServer | TCP 5678 | `submitLog` dos peers |
| cada peer | TCP 5679 | `start` do comparisonServer |
| GroupMngr | TCP 5680 | `register`, `list`, `unregister`, `stop` |
| cada peer | UDP 6789 | multicast entre peers (`READY`, `DATA`, `END`, ACK) |

**Configuração (contrato C4, #15).** A configuração é 100% por variáveis de ambiente:

| Variável | Tipo | Padrão |
|---|---|---|
| `SERVER_ADDR` | obrigatória | — (endereço do comparisonServer) |
| `GROUPMNGR_ADDR` | obrigatória | — (endereço do GroupMngr) |
| `N_PEERS` | opcional | 6 |
| `SERVER_PORT`, `PEER_TCP_PORT`, `GROUPMNGR_TCP_PORT`, `PEER_UDP_PORT` | opcionais | 5678, 5679, 5680, 6789 |
| `PEER_ADVERTISE_IP` | opcional | IP que o peer registra no GroupMngr, quando definido |
| `PEER_IP_MODE` | opcional | `public` (consulta `api.ipify.org`) ou `local` (IP da própria máquina ou contêiner) |

[constMP.py](constMP.py) lê tudo do ambiente. Endereço ausente ou em branco vira `None`, e o import não falha (os testes importam o módulo sem as variáveis). Cada programa chama `constMP.check_required(...)` ao começar: o comparisonServer e o peer exigem `SERVER_ADDR` e `GROUPMNGR_ADDR` e saem com `ERROR: required environment variable(s) not set: ...` se faltar alguma; o peer faz isso no começo de `main()`, antes de abrir as portas. O GroupMngr só escuta e não exige endereço. [netconfig.py](netconfig.py) escolhe o IP que o peer registra: `PEER_ADVERTISE_IP`, se definida; senão `PEER_IP_MODE=public` (padrão, consulta o ipify) ou `local` (nome da máquina). Outro valor de `PEER_IP_MODE` encerra o peer com `ERROR:`. Na AWS, o IP público da VM recebe o UDP (o provedor traduz 1:1 para o IP privado, com a porta liberada no security group) e é o único que funciona entre regiões; o IP privado em `PEER_ADVERTISE_IP` só serve com todas as VMs na mesma VPC. Atrás de um NAT doméstico ou compartilhado, o IP público não recebe o UDP dos outros peers.

**IP público × privado e o ACK casado por ID (#12).** O peer registra um IP no GroupMngr (por padrão o público) e os outros enviam para esse IP. Numa nuvem, esse IP não é necessariamente o IP de origem que os outros veem nos pacotes dele. A máquina costuma conhecer só o IP privado, o provedor traduz o endereço (NAT), e o tráfego dentro da mesma rede privada, ou um contêiner atrás da ponte do Docker, pode aparecer com outro endereço.

Antes da #12 o ACK era casado pelo IP de origem do pacote: a pendência era guardada com o IP de destino registrado (`pending_key(dest, msg)`), e o ACK era procurado com o IP de quem o enviou (`key_from_ack(ack, addr[0])`). Se os dois diferissem, o ACK chegava mas não casava com nada. O remetente retransmitia até `MAX_RETRIES`, imprimia `ERROR: giving up on ...` e a rodada terminava lenta e com erro, embora a mensagem tivesse sido entregue. A resposta também era endereçada pelo IP de origem, `(addr[0], 6789)`.

Agora o ACK é casado pelo ID de quem confirma, o campo `acker` que a mensagem já carrega (`["ACK", rodada, acker, tipo, remetente, seq]`): `handleAck` procura a pendência com `peerAddrs[acker]`, o IP registrado desse peer na lista da rodada. O ACK vai para `peerAddrs[remetente]`, não para o IP de origem do pacote. Um ACK com `acker` fora da lista é descartado, e uma mensagem de remetente fora da lista fica sem ACK; os dois casos imprimem o motivo. Os testes em [tests/test_multicast.py](tests/test_multicast.py) simulam um pacote vindo de um IP diferente do registrado.

## Resultados

Docker Compose, 6 peers, `WORKLOAD_SEED=42`, commit `1297929` com a árvore limpa (o cabeçalho de cada arquivo traz o commit e o comando). Em todos os cenários o script saiu com código 0, a Métrica 1 passou nos 6 peers em todas as rodadas, o `check_logs.py` terminou OK e não houve linha `ERROR`, `WARNING` nem `giving up`. O resumo está em [parte2-resumo.md](docs/evidencias/parte2-resumo.md).

| Cenário | Arquivo | Rodadas × msgs | Métrica 2 | Métrica 3 |
|---|---|---|---|---|
| sem netem, `random` | [parte2-sem-netem.txt](docs/evidencias/parte2-sem-netem.txt) | 3 × 20 | 2, 4, 2 | 3 de 3 `CONSISTENT` |
| `delay 50ms 40ms loss 5%`, `random` | [parte2-netem.txt](docs/evidencias/parte2-netem.txt) | 3 × 20 | 120, 118, 118 | 3 de 3 `DIVERGENT` |
| `delay 50ms 40ms`, `tanenbaum` | [parte2-tanenbaum.txt](docs/evidencias/parte2-tanenbaum.txt) | 5 × 1 | 6 em todas | 4 de 5 `DIVERGENT` |
| `delay 20ms 10ms loss 10%`, `random` | [parte2-ack-id.txt](docs/evidencias/parte2-ack-id.txt) | 2 × 20 | 120, 120 | 2 de 2 `DIVERGENT` |

Sem netem, a rede local entrega quase tudo na ordem de envio: a Métrica 2 marcou poucas posições, e os saldos coincidiram nas três rodadas (`Balance diff: A=0 B=0`).

Com atraso e 5% de perda, a Métrica 1 continuou OK e as três rodadas divergiram: `Balance diff` de `A=35930 B=13582`, `A=15134 B=33951` e `A=15330 B=25910` centavos, com 9, 15 e 11 comandos de resultado diferente entre réplicas (um `SACAR` aceito numa réplica e recusado em outra). Cada peer fez de 6 a 17 retransmissões por rodada e reteve de 12 a 38 mensagens na fila FIFO.

No cenário de Tanenbaum, quatro das cinco rodadas terminaram com `Balance diff: A=100 B=0` e 0 comandos de resultado diferente: o depósito e os juros devolvem `OK` em toda réplica, e só a ordem muda o saldo, em 100 centavos. A rodada 4 terminou `CONSISTENT`.

O último cenário é o critério da #12: com 10% de perda, de 16 a 35 retransmissões por peer e rodada, todas confirmadas, sem `giving up`.

## Demonstração na nuvem

Executado na AWS (Learner Lab) com o código de `origin/main` (`480815a`, que contém a #12). Quatro VMs `t3.micro` com Amazon Linux 2023 e `--network host`: os servidores e os peers 1 e 2 em us-east-1, o peer 0 em us-west-2. `N_PEERS=3`, `PEER_IP_MODE=public`, `WORKLOAD_SEED=42`; os servidores e os peers se acharam só pelos IPs públicos. A saída do comparisonServer está em [parte2-nuvem.txt](docs/evidencias/parte2-nuvem.txt).

| Cenário | Rodadas × msgs | Métrica 1 | Métrica 2 | Métrica 3 |
|---|---|---|---|---|
| `WORKLOAD=tanenbaum` | 5 × 1 | OK nos 3 peers em todas | 0, 0, 2, 0, 2 | 5 de 5 `CONSISTENT` (`A=111000 B=100100`) |
| `WORKLOAD=random` | 2 × 20 | OK nos 3 peers em todas | 39, 44 | 2 de 2 `DIVERGENT` |

Entre regiões, sem netem, o protocolo entregou tudo: cada log teve as 3 ou as 60 mensagens esperadas, sem falta, duplicata ou violação de FIFO.

No `random`, as duas rodadas divergiram e a divisão seguiu a geografia: a réplica de us-west-2 (peer 0) ficou num grupo e as duas de us-east-1 (peers 1 e 2) no outro. `Balance diff`: `A=94 B=1920` na primeira rodada e `A=1913 B=0` na segunda, com 0 comandos de resultado diferente; só a posição dos `JUROS` entre os outros comandos mudou o saldo.

No `tanenbaum` as cinco rodadas foram `CONSISTENT`, com `A=111000` em todas as réplicas, ou seja, `(100000 + 10000) × 1,01`: o depósito do peer 0 chegou antes dos juros do peer 1 em todas as réplicas. Divergir nesse cenário depende de as duas mensagens se cruzarem no caminho. No Compose com `delay 50ms 40ms` isso aconteceu em 4 de 5 rodadas ([Resultados](#resultados)); nesta execução na nuvem, não aconteceu.

O roteiro está em [docs/execucao-distribuida.md](docs/execucao-distribuida.md). Antes da nuvem, os scripts foram provados localmente com `--network host` e um peer ([parte2-host-network.txt](docs/evidencias/parte2-host-network.txt)).

## Melhorias do código-base

O registro completo, com o que era, por que era problema e o que mudou, está em [CHANGES.md](CHANGES.md). Já feitas na Parte 2:

- **Camadas (#3).** O peer misturava orquestração, sockets, threads e protocolo no mesmo arquivo, o que acoplava a aplicação ao FIFO. O protocolo de entrega foi movido sem mudança de comportamento para [multicast.py](multicast.py) (`ReliableFifoMulticast`), com a interface `multicast`/`on_deliver`. `get_public_ip` foi para [netconfig.py](netconfig.py). O peer não importa mais `socket` nem `reliability`.
- **JSON no lugar de `pickle` (#2).** `pickle.loads` sobre bytes da rede executa código arbitrário, e uma tupla mal formada só falhava lá dentro do protocolo. [transport.py](transport.py) codifica em JSON, valida tipo e número de campos de cada mensagem (uma mensagem inválida é descartada com aviso, sem derrubar a thread receptora) e recusa no envio uma mensagem maior que 1024 bytes, em vez de deixá-la chegar truncada. O `DATA` ganhou a 5ª posição, o `payload`.
- **Banco (#4).** [bank.py](bank.py), lógica pura e só com inteiros: `apply` nunca lança exceção, e `state_hash` segue o C2.
- **Carga (#6).** [workload.py](workload.py), lógica pura: modos `random` (reproduzível por semente, rodada e peer) e `tanenbaum`.
- **Peer como réplica (#5).** O peer aplica cada entrega no banco, sob uma trava própria. O estado é zerado antes de cada rodada, e uma entrega atrasada da rodada anterior é ignorada em vez de cair no banco já zerado. O relatório C2 é gravado por rodada em `logfile<ID>-r<N>.json` e enviado ao comparisonServer por `submitLog`. Um `WORKLOAD` inválido encerra o peer na partida.
- **Partida do peer em `main()` (#5).** Importar o módulo abria a porta TCP e entrava no laço de rodadas, o que impedia testar o peer sem rede. Agora tudo isso está em `main()`, e [tests/test_peer.py](tests/test_peer.py) testa o relatório, a guarda de rodada e o envio sem rede.
- **Métrica 3 (#7).** O comparisonServer compara o estado final das réplicas (hash, diferença de saldo, comandos com resultado diferente). Antes só media ordem, e a divergência do estado não aparecia em lugar nenhum.
- **Sem endereço fixo (#15).** `SERVER_ADDR` e `GROUPMNGR_ADDR` caíam num IP fixo de uma máquina na nuvem quando faltavam, e as portas eram constantes. Agora tudo vem do ambiente, e a falta de um endereço obrigatório encerra o programa na partida com mensagem clara.
- **Execução sem Compose (#16).** Scripts `run_servers.sh` e `run_peer.sh` com `--network host` e o guia [docs/execucao-distribuida.md](docs/execucao-distribuida.md).
- **ACK casado por ID (#12).** O ACK era casado e respondido pelo IP de origem do pacote, que na nuvem pode não ser o IP registrado; o remetente retransmitia até desistir. Agora o ACK é casado pelo `acker` e enviado ao IP registrado do remetente, os dois tirados da lista de peers da rodada.

Cada módulo novo tem testes de unidade sem rede em [tests/](tests/).

## Limitações

- **N fixo.** O tamanho do grupo é lido na partida (`N_PEERS`). O comparisonServer espera exatamente N relatórios, e cada rodada espera `READY` e `END` de N peers. Ninguém entra nem sai no meio do experimento.
- **ID = posição na lista do GroupMngr.** O comparisonServer numera os peers pela ordem de `list()`, e o peer monta a tabela ID → IP com a mesma lista. Se a lista mudar de ordem entre rodadas, o mesmo processo pode receber outro ID. O ID estável (#8) fica para a Parte 3.
- **Modo interativo não espera os N peers.** Com `AUTO_ROUNDS` o comparisonServer espera até 60 s pelos registros; no modo interativo ele chama `start` com quem já estiver na lista. Esperar os N peers também nesse modo (#9) fica para a Parte 3.
- **Peer que reinicia trava os outros.** O processo novo começa da rodada 1, enquanto os outros estão numa rodada adiante. As mensagens dele são tratadas como de rodada passada, e os outros esperam o `READY` dele até o `ROUND_TIMEOUT_S` (120 s), quando a rodada termina com `ERROR`.
- **Sem autenticação.** O XML-RPC (5678, 5679, 5680) e o UDP 6789 aceitam qualquer um que alcance a porta: dá para registrar um peer falso, chamar `start`, `stop` ou `submitLog`, ou injetar comandos no banco. O JSON validado impede execução de código, mas não impede um pacote forjado. Na nuvem, restrinja as portas aos IPs do grupo.
- **A guarda de rodada lê a camada de entrega.** O `on_deliver` não recebe o número da rodada, então o peer descobre a rodada da entrega lendo `mcast.currentRound`. Uma camada de entrega nova (Parte 3) precisa expor a rodada que está entregando, ou passar a entregá-la no callback (ver a seção #5 do [CHANGES.md](CHANGES.md)).
- **Um datagrama por comando**, de até 1024 bytes codificado, o tamanho do `recvfrom`.
- **Divergência por projeto.** Nada nesta parte coordena a ordem entre remetentes. Ordem total, ordem causal, sequenciador e relógios de Lamport são das Partes 3 e 4.

## Ganchos para a Parte 3

- **Interface de entrega estável.** `multicast(payload)` e `on_deliver(sender, seq, payload)`. Basta trocar a classe de entrega para trocar a garantia de ordem; `bank.py`, `workload.py` e o relatório ficam como estão.
- **Aplicação desacoplada do FIFO.** `multicast.py` não importa a aplicação, e o peer não importa `socket`, `reliability` nem `transport`.
- **Payload genérico.** O `DATA` carrega um `dict` qualquer. A camada de entrega não interpreta comandos.
- **Réplica determinística.** Só inteiros, o estado é zerado por rodada e o `hash` é canônico. Mesma ordem de entrega dá o mesmo `hash` em qualquer máquina.
- **Mesmo experimento, mesma medida.** O modo `tanenbaum` e o `WORKLOAD_SEED` reproduzem a carga, e a Métrica 3 (#7) é a medida que a Parte 3 precisa levar a "todas as réplicas iguais".
- **ACK pelo ID (#12) e IDs estáveis (#8).** O protocolo já não depende do IP de origem do pacote; com a #8 deixa também de depender da ordem da lista.

## Base: Parte 1

Estado final na tag [`parte1-final`](https://github.com/beatrizgerogiannis/mpcomm-parte2/tree/parte1-final), com o [README completo da Parte 1](https://github.com/beatrizgerogiannis/mpcomm-parte2/blob/parte1-final/README.md). Em resumo:

- **Cliente-servidor em XML-RPC.** As interações GroupMngr, comparisonServer e peer saíram de TCP com `pickle` e `recv` de tamanho fixo para `xmlrpc` da biblioteca padrão, nas mesmas portas. O `register` é idempotente por IP, e o `unregister` existe. A comparação sockets × RPC (linhas, bytes e tempo) está no README da tag. A integração está descrita em [docs/integracao-rpc.md](docs/integracao-rpc.md).
- **Multicast confiável em UDP.** `READY`, `DATA` e `END` têm ACK positivo e retransmissão por timeout (`RETRANS_TIMEOUT_MS`, `MAX_RETRIES`). Duplicata recebe outro ACK e é descartada. As rodadas têm número, e há o teto `ROUND_TIMEOUT_S`. A lógica pura está em [reliability.py](reliability.py).
- **FIFO por remetente.** A fila de hold-back segura uma sequência maior até a lacuna fechar. Evidência antes e depois: [docs/evidencias/fifo-antes.txt](docs/evidencias/fifo-antes.txt) e [docs/evidencias/fifo-depois.txt](docs/evidencias/fifo-depois.txt).
- **Simulação de rede.** `NETEM` filtrado só para o UDP 6789, e [netsim.py](netsim.py) no processo. Execuções com RPC, confiabilidade e FIFO: [docs/evidencias/rpc-fifo-loss10.txt](docs/evidencias/rpc-fifo-loss10.txt) e [docs/evidencias/rpc-fifo-delay20-loss10.txt](docs/evidencias/rpc-fifo-delay20-loss10.txt).
- **Verificação.** Métricas 1 e 2 no comparisonServer, [tests/check_logs.py](tests/check_logs.py) e [scripts/run_scenario.sh](scripts/run_scenario.sh).
- **Correções do código original.** Espera ocupada, corrida do contador entre rodadas, índices da comparação, registro duplicado, `recv` truncado e `tc netem` derrubando ARP e TCP. Estão nos Passos 1 a 6 do [CHANGES.md](CHANGES.md).
