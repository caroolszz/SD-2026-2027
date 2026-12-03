# Sprint E2-03 · Comunicação Líder–Réplicas, Colocação e Escrita Replicada

Relatório de estudo e guião para a apresentação. Explica **o que foi feito**, **porquê**, **onde está no código** (com ligações para as linhas), **como se verifica cada critério de aceitação** e as **perguntas prováveis com resposta**.

> Ficha: <https://github.com/cunhaestgv/SD-2026-2027/issues/22> · Base: Sprint E2-02 (registo durável, chunks e cifra no líder).

---

## Índice

0. [Entregáveis e como correr](#0-entregáveis-e-como-correr)
1. [Pontos ambíguos e decisões tomadas](#1-pontos-ambíguos-e-decisões-tomadas)
2. [O que é, em poucas palavras](#2-o-que-é-em-poucas-palavras)
3. [Conceitos](#3-conceitos)
4. [Arquitetura e classes](#4-arquitetura-e-classes)
5. [Protocolo e formatos (com exemplos reais)](#5-protocolo-e-formatos-com-exemplos-reais)
6. [Fluxos passo a passo](#6-fluxos-passo-a-passo)
7. [Mapa do código](#7-mapa-do-código)
8. [Concorrência](#8-concorrência)
9. [Falhas e recuperação](#9-falhas-e-recuperação)
10. [Critérios de aceitação: como se verifica cada um](#10-critérios-de-aceitação-como-se-verifica-cada-um)
11. [Testes](#11-testes)
12. [Experiências (resultados reais)](#12-experiências-resultados-reais)
13. [Perguntas prováveis na apresentação](#13-perguntas-prováveis-na-apresentação)
14. [Limitações que se mantêm](#14-limitações-que-se-mantêm)
15. [Resumo de uma página](#15-resumo-de-uma-página)

---

## 0. Entregáveis e como correr

Dois projetos Maven, pacote `tpf`:

- [tpf-lider/](tpf-lider/): copiado do E2-02 e evoluído.
- [tpf-replica/](tpf-replica/): novo, só com o JDK.

**tpf-lider**

| Ficheiro | Estado | Resumo |
|---|---|---|
| [PubSubHub.java](tpf-lider/src/main/java/tpf/PubSubHub.java) | **novo** | `extends WebSocketServer`: estados da ligação, tokens, desafio-resposta, subscrições, `publish`, entrega de `tpf-lider` ao líder |
| [ChavesReplicas.java](tpf-lider/src/main/java/tpf/ChavesReplicas.java) | **novo** | `replicas.txt` (`id;chavePublicaB64`), reescrito atomicamente |
| [Ed25519.java](tpf-lider/src/main/java/tpf/Ed25519.java) | **novo** | Gerar, carregar (X.509/PKCS#8), assinar e verificar, só com o JDK |
| [HeartbeatMonitor.java](tpf-lider/src/main/java/tpf/HeartbeatMonitor.java) | **novo** | VIVA / SUSPEITA / MORTA de uma réplica, pelo tempo desde o último HB |
| [ReplicaRegistry.java](tpf-lider/src/main/java/tpf/ReplicaRegistry.java) | **novo** | Estado, quota, usados, reservados; `reserveAndChoose` atómico |
| [Placement.java](tpf-lider/src/main/java/tpf/Placement.java) | **novo** | Rendezvous hashing ponderado: `livre^ALFA / -ln(u)` |
| [Catalog.java](tpf-lider/src/main/java/tpf/Catalog.java), [EntradaCatalogo.java](tpf-lider/src/main/java/tpf/EntradaCatalogo.java) | **novos** | `catalogo.txt`: onde estão as cópias, SELADO/DURAVEL |
| [Replicador.java](tpf-lider/src/main/java/tpf/Replicador.java) | **novo** | Caminho de escrita replicada: rondas, `STORE`, validação dos `ACK`, timeouts |
| [Publicador.java](tpf-lider/src/main/java/tpf/Publicador.java) | **novo** | Interface do `publish`. Nos testes, um hub falso |
| [Ficheiros.java](tpf-lider/src/main/java/tpf/Ficheiros.java) | **novo** | Escrita atómica (temporário + fsync + `ATOMIC_MOVE`) |
| [Lider.java](tpf-lider/src/main/java/tpf/Lider.java) | **novo** | Junta tudo, sem Discord. Trata `HB`/`INVENTARIO`/`ACK` e produz o texto de `/estado` |
| [LiderConsola.java](tpf-lider/src/main/java/tpf/LiderConsola.java) | **novo** (extra) | O mesmo líder comandado pela consola, para as experiências sem Discord |
| [ExperienciaColocacao.java](tpf-lider/src/main/java/tpf/ExperienciaColocacao.java) | **novo** | Experiência 5 |
| [Wire.java](tpf-lider/src/main/java/tpf/Wire.java) | alterado | Constantes do sprint, `maioria(r)`, `acksNecessarios(r, wMin)`, tópicos, ficheiros |
| [Arquivo.java](tpf-lider/src/main/java/tpf/Arquivo.java) | alterado | Callback `AoSelar` depois de gravar cada chunk; `Eventos` partilhado |
| [LeaderBot.java](tpf-lider/src/main/java/tpf/LeaderBot.java) | alterado | Usa o `Lider`; `/estado`, `/replica-token` (efémero), `/replica-remover` |
| [pom.xml](tpf-lider/pom.xml) | alterado | + `org.java-websocket:Java-WebSocket:1.6.0` |
| [README.md](tpf-lider/README.md) | alterado | Mensagens, N réplicas, sincronização, decisões, experiências, **questões de reflexão** |
| `src/test/java/tpf/*Test.java` | 5 novos + 1 alterado | 81 testes no total (ver §11) |

**tpf-replica**

| Ficheiro | Resumo |
|---|---|
| [ReplicaService.java](tpf-replica/src/main/java/tpf/ReplicaService.java) | `main <id> <url> <quotaBytes> [token]`: ligação, autenticação, HB, inventário, `STORE`/`ACK`, backoff |
| [Armazem.java](tpf-replica/src/main/java/tpf/Armazem.java) | `dados-<id>/<chunkId>.bin/.hdr`: quota, verificação do hash, gravação atómica, inventário |
| [ParChaves.java](tpf-replica/src/main/java/tpf/ParChaves.java) | Par Ed25519 em `dados-<id>/` (PKCS#8 + X.509, só o dono tem acesso) |
| [Ed25519.java](tpf-replica/src/main/java/tpf/Ed25519.java), [Ficheiros.java](tpf-replica/src/main/java/tpf/Ficheiros.java), [Wire.java](tpf-replica/src/main/java/tpf/Wire.java), [EventosReplica.java](tpf-replica/src/main/java/tpf/EventosReplica.java) | Assinaturas, escrita atómica e permissões, parâmetros, `eventos-<id>.txt` |
| [ArmazemTest](tpf-replica/src/test/java/tpf/ArmazemTest.java), [ParChavesTest](tpf-replica/src/test/java/tpf/ParChavesTest.java) | 8 testes |

**Correr**

```powershell
# líder (na pasta tpf-lider)
mvn test                                                            # 81 testes, sem Discord
mvn compile exec:java                                               # líder + Discord + hub no porto 8765
mvn -q compile exec:java "-Dexec.mainClass=tpf.LiderConsola"        # o mesmo líder, sem Discord
mvn -q compile exec:java "-Dexec.mainClass=tpf.ExperienciaColocacao" "-Dexec.args=10000"

# réplicas (na pasta tpf-replica)
mvn -q compile
java -cp target/classes tpf.ReplicaService r1 ws://localhost:8765 8388608 <token>   # 1.º registo
java -cp target/classes tpf.ReplicaService r1 ws://localhost:8765 8388608           # seguintes
mvn test                                                            # 8 testes
```

---

## 1. Pontos ambíguos e decisões tomadas

Convém **declarar estas escolhas** na apresentação.

| # | O que a ficha deixa em aberto | O que foi feito | Porquê |
|---|---|---|---|
| D1 | Como sabe a réplica que a `PROVA` foi aceite? | O hub responde **`OK;<id>`**, e `ERRO;<motivo>` antes de desligar. Não estão na ficha. | A réplica só subscreve e envia `HB` depois de autenticada. O backoff só volta a 1 s depois de uma ligação "bem-sucedida", e o `OK` é o sinal disso. |
| D2 | Réplica já registada que volta a mandar `OLA` com chave e token (ex.: o script passa sempre o token). | Com a **mesma chave**: aceite como religação, e o token é ignorado. Com **outra chave**: recusada (como pede a ficha). A réplica grava a marca `dados-<id>/registada` e, daí em diante, envia só `OLA;<id>`. | Assim a réplica não fica bloqueada por um token que já foi consumido, e o id continua preso à chave. |
| D3 | Duas ligações autenticadas do mesmo id. | A nova fecha a antiga. | Uma réplica que reinicia pode deixar uma ligação TCP "meio aberta". A nova provou a posse da chave. |
| D4 | Quando se verifica e quando se consome o token? | Verifica-se no `OLA` (falha cedo) e consome-se **só depois de uma `PROVA` válida**, numa operação atómica (verificar + remover). Se a gravação de `replicas.txt` falhar, o token é devolvido. | É o que a ficha pede, e dois registos simultâneos com o mesmo token nunca têm ambos sucesso. |
| D5 | `MAX_RONDAS`: total de rondas ou só repetições? | **Total**, contando a 1.ª (3 = 1 + 2 repetições). Uma ronda sem candidatos também espera `ACK_TIMEOUT_MS`. | Leitura de "repete até … esgotar `MAX_RONDAS`". Esperar dá tempo a uma réplica de voltar. |
| D6 | O que fazer à reserva de uma réplica que responde com hash errado? | É **libertada logo**. A réplica fica nas "tentadas" e não volta a ser escolhida para esse chunk. | Não vai haver ACK válido dessa réplica, por isso não faz sentido esperar pelo timeout para libertar o espaço. |
| D7 | ACK que chega depois do `ACK_TIMEOUT_MS` da sua ronda. | Aceite **enquanto a escrita do chunk está em curso** (conta só nos `usados`, porque a reserva já foi libertada). Depois de a escrita terminar → `ACK-REJEITADO … fora de tempo`. | A cópia existe e é válida. Depois do fim, o estado da escrita já não existe e a cópia órfã fica para a reconciliação. |
| D8 | Que `n` aparece em `SUBREPLICADO <chunkId> <n>/<R>`? | Na ronda: confirmadas + escolhidas (o máximo que esta ronda pode atingir). No fim das rondas, outra vez com as cópias reais e `(fim, k rondas)`. | O primeiro avisa logo que não há réplicas suficientes. O segundo diz como o chunk ficou. |
| D9 | `RONDA <chunkId> <k>`: também para a 1.ª? | Sim, com `k = 1, 2, 3` e a lista das escolhidas. | Facilita seguir a escrita no ficheiro de eventos. |
| D10 | Chunks que já estavam em `selados/` (selados no E2-02, ou o líder parou entre gravar o chunk e o catálogo). | No arranque entram no catálogo como SELADO e seguem o caminho de escrita **depois de `MORTA_MS`** (para as réplicas terem tempo de religar). Os que **já estão** no catálogo com menos de R cópias não são tocados. | Mantém o catálogo coerente com `selados/`. Reparar cópias em falta é a reconciliação, que a ficha põe fora do âmbito. |
| D11 | `HB`/`INVENTARIO` com um `<id>` diferente do da ligação. | `ERRO` e ignorados. | A mesma regra do ACK: só conta o id autenticado. |
| D12 | O que fazer com o `INVENTARIO`? | Só se regista um evento com as diferenças face ao catálogo (`em falta na réplica`, `a mais na réplica`). | Corrigir as diferenças é reconciliação (próximo sprint). |
| D13 | Que "tamanho" conta para a quota e o catálogo? | O do **`.bin`** (o `.hdr` tem ~60 B). Os `usados` da réplica também são a soma dos `.bin`, como pede a ficha. | Coerência entre líder e réplica. |
| D14 | Tokens depois de um reinício do líder. | Só existem **em memória**: os que não foram usados deixam de valer. | Um token é um segredo de curta duração. Não vale a pena escrevê-lo em disco. |
| D15 | `/replica-remover` de uma réplica com um `HB` ainda a caminho. | A réplica fica numa lista de removidas e os seus `HB` são ignorados até se registar outra vez, com um token novo. | Senão um `HB` atrasado voltava a pô-la na colocação. |
| D16 | Ids e chunkIds viram nomes de tópicos e de ficheiros. | Ids `[A-Za-z0-9_-]{1,64}`. Na réplica, o chunkId tem de ser 64 hex minúsculos. | Impede `../` (path traversal) num `STORE` mal intencionado e `;` nos campos. |
| D17 | O `STORE` vai embrulhado com o nome do tópico? | Não: o hub envia a mensagem tal como está (`STORE;…`). | Cada réplica só subscreve o seu tópico, por isso o tópico não acrescenta informação. |

---

## 2. O que é, em poucas palavras

No E2-02 os chunks cifrados ficavam só no disco do líder. Agora o líder **espalha-os por réplicas voluntárias**:

1. O administrador gera um **token** com `/replica-token` e entrega-o à mão a quem arranca a réplica.
2. A réplica liga-se ao hub WebSocket do líder e **regista-se**: envia o id, a sua chave pública Ed25519 e o token, e prova que tem a chave privada assinando um desafio. Nas ligações seguintes já não precisa de token.
3. A réplica envia um **heartbeat** de 2 em 2 s com o espaço que ocupa e a quota. Sem heartbeats, o líder passa-a a SUSPEITA (6 s) e a MORTA (10 s).
4. Cada chunk selado é enviado (`STORE`) a **R = 3 réplicas**, escolhidas por **rendezvous hashing ponderado pelo espaço livre**.
5. Cada réplica grava o chunk e só depois responde **`ACK`**. Com **2 ACK válidos** (`max(W_MIN, maioria de 3)`) o chunk passa a **DURAVEL**. Se faltarem cópias ao fim de 4 s, há uma nova ronda com outras réplicas (até 3 rondas).
6. O **catálogo** (`catalogo.txt`) guarda, para cada chunk, o intervalo de LSN, o tamanho, onde estão as cópias e o estado.

As réplicas só guardam bytes cifrados: nunca recebem a `master.key`, o catálogo nem registos em claro.

---

## 3. Conceitos

### 3.1 Pub/sub e tópicos

Quem publica não envia diretamente a quem recebe: publica num **tópico**, e o hub entrega a quem o subscreveu. Aqui o hub corre **dentro do processo do líder**, por isso o tópico `tpf-lider` não passa pela rede: o hub chama um método do líder. Há um tópico por réplica (`tpf-r-<id>`), para que um `STORE` só chegue à réplica escolhida, e um tópico de difusão (`tpf-ctl`), que só é usado a partir do próximo sprint. O hub também faz de **controlo de acesso**: cada réplica só pode subscrever os seus tópicos e só pode publicar em `tpf-lider`.

### 3.2 Autorização vs autenticação

- **Autorização** ("esta réplica pode entrar?"): é o **token**, decisão de um administrador, entregue por um canal à parte, de uso único e com validade de 10 minutos.
- **Autenticação** ("é mesmo a réplica `r1`?"): é o **Ed25519**. No 1.º registo o hub fica com a chave pública. A partir daí, quem prova ter a chave privada correspondente é a `r1`.

Gerar um par de chaves é grátis, por isso o Ed25519 sozinho não impediria qualquer máquina de se registar (ataque **Sybil**). O token sozinho seria um segredo partilhado, reutilizável por quem o intercetasse.

### 3.3 Desafio-resposta e nonce

Em vez de enviar um segredo, a réplica **assina um valor novo** escolhido pelo hub (o **nonce**, 32 bytes de `SecureRandom`, diferente em cada ligação). Quem escuta a troca vê a assinatura, mas ela só vale para aquele nonce. Repeti-la numa ligação nova falha (ataque de **repetição**/replay). O nonce é descartado depois de uma tentativa, por isso não é possível ir tentando assinaturas sobre o mesmo desafio.

A mensagem assinada é `"tpf-registo|" + id + "|" + nonceB64`:

- o **id** prende a assinatura à identidade reclamada;
- o **prefixo** separa domínios: a mesma chave a assinar outra coisa noutro contexto nunca produz algo válido aqui.

### 3.4 Ed25519 e formatos de chave

Ed25519 é um esquema de assinatura com curvas elípticas: chave pública de 32 B, assinatura de 64 B, determinístico (não precisa de aleatoriedade para assinar). No JDK 15+ existe com o nome `"Ed25519"`:

- `getEncoded()` da chave pública devolve **X.509** (SubjectPublicKeyInfo, 44 B).
- `getEncoded()` da privada devolve **PKCS#8** (48 B).
- Para as ler de volta usam-se `X509EncodedKeySpec` e `PKCS8EncodedKeySpec` com `KeyFactory`.

Todas as chaves em `replicas.txt` começam por `MCowBQYDK2VwAyEA`: é o cabeçalho X.509 com o OID do Ed25519 (1.3.101.112). Os 32 bytes seguintes são a chave.

### 3.5 Detetor de falhas por heartbeat

O líder não consegue distinguir uma réplica **morta** de uma **lenta** ou com a rede cortada: só sabe há quanto tempo não recebe nada. Por isso há dois níveis:

- **SUSPEITA** (6 s = 3 HB em falta): ainda é candidata, porque pode ser só um atraso.
- **MORTA** (10 s = 5 HB em falta): deixa de receber chunks novos.

Basta um HB para voltar a VIVA. É um detetor **imperfeito** (pode enganar-se), mas um engano só faz com que a réplica deixe temporariamente de receber chunks novos.

### 3.6 Rendezvous hashing ponderado (HRW)

Para cada chunk, cada réplica recebe uma pontuação, e ficam as `count` melhores:

```
u         = (v + 0.5) / 2^53,   v = primeiros 53 bits de SHA-256(chunkId + "|" + replicaId)   ∈ ]0,1[
pontuação = livre^α / -ln(u)
```

- **Determinístico**: depende só do chunk, das réplicas candidatas e do seu espaço livre. Não há tabela de colocação para guardar, e qualquer pessoa com os mesmos dados recalcula a mesma escolha.
- **Proporcional ao peso**: `-ln(u)` é uma variável exponencial de taxa 1, por isso `-ln(u)/w` é exponencial de taxa `w`. O **mínimo** de exponenciais independentes é a de índice `i` com probabilidade `w_i/Σw`, e maximizar `w/-ln(u)` é o mesmo que minimizar `-ln(u)/w`. Com α = 1 o peso é o espaço livre. A fórmula ingénua `w·u` **não** dá probabilidades proporcionais a `w`.
- **Pouca perturbação**: se entrar ou sair uma réplica, só mudam os chunks em que ela estava (ou passa a estar) entre as melhores. Os outros mantêm a escolha. Isto importa para a reconciliação do próximo sprint.
- `+0.5` garante que `u` nunca é 0 nem 1, por isso `-ln(u)` nunca é 0 nem infinito.

### 3.7 Reservas

O espaço livre que o líder conhece vem do último HB, que tem até 2 s de atraso. Sem reservas, vários chunks selados seguidos veriam todos o mesmo espaço livre e podiam ser todos enviados para a mesma réplica, mesmo sem caberem. Por isso:

```
livre efetivo = quota − usados − reservados
reserveAndChoose:  escolhe  +  reservados += tamanho      (numa só secção sincronizada)
ACK válido:        reservados −= tamanho; usados += tamanho      (confirmarReserva)
timeout:           reservados −= tamanho                         (libertar)
```

### 3.8 Durabilidade: `W_MIN` e maioria

`W` é o número de confirmações necessárias para declarar uma escrita durável. Aqui `W = max(W_MIN, ⌊R/2⌋+1)`:

- 2 com R = 3;
- 3 com R = 5;
- 2 com R = 1 (o `W_MIN` impede que uma única cópia conte como durável).

Isto **não** é um quórum de consistência: há um só escritor e os chunks são imutáveis, por isso não há versões em conflito. É apenas uma medida de quantas falhas o chunk aguenta depois de declarado durável.

### 3.9 Escrita atómica e "ACK só depois de gravar"

Temporário + `force(true)` + `ATOMIC_MOVE`: depois de uma queda existe o ficheiro antigo completo ou o novo completo, nunca metade. É usado em `replicas.txt`, `catalogo.txt` e nos `.bin`/`.hdr` das réplicas. O `ACK` é uma promessa ("está em disco"), por isso só sai depois do `ATOMIC_MOVE`.

### 3.10 Backoff exponencial

Quando o líder cai, as réplicas tentam religar com intervalos crescentes: 1, 2, 4, 8, 16, 30, 30… s. Isto evita martelar um servidor que está em baixo e, quando volta, evita que todas as réplicas liguem ao mesmo tempo. Depois de uma ligação bem-sucedida o intervalo volta a 1 s.

---

## 4. Arquitetura e classes

```
                       Discord (JDA)                                    consola
                            │                                              │
                       LeaderBot ─────────────────┐            ┌──── LiderConsola
                                                  ▼            ▼
┌──────────────────────────── processo do líder ─────────────────────────────────────┐
│  Lider                                                                              │
│   ├─ Arquivo (E2-02) ──selou(chunk, lsnDe, lsnAte)──► Replicador                    │
│   │                                                    │  ├─► Catalog ─► catalogo.txt
│   │                                                    │  ├─► ReplicaRegistry      │
│   │                                                    │  │     └─ HeartbeatMonitor por réplica
│   │                                                    │  │     └─ Placement.choose │
│   │                                                    │  └─► publish("tpf-r-<id>", STORE…)
│   │                                                    ▼                            │
│   └─ PubSubHub (WebSocketServer :8765) ── ChavesReplicas ─► replicas.txt            │
│         │  ▲    "PUB;tpf-lider;…" → Lider.mensagemDeReplica(idAutenticado, …)      │
└─────────┼──┼────────────────────────────────────────────────────────────────────────┘
          │  │  WebSocket (ws://)
   ┌──────┘  └──────┐  ...
   ▼                ▼
ReplicaService r1   ReplicaService r2      (processos separados, projeto tpf-replica)
 ├─ ParChaves  (dados-r1/chave-*.{pk8,x509})
 ├─ Armazem    (dados-r1/<chunkId>.bin/.hdr)
 └─ EventosReplica (eventos-r1.txt)
```

| Classe | Responsabilidade | Sincronização |
|---|---|---|
| `PubSubHub` | Máquina de estados por ligação, tokens, encaminhamento | `Sessao` por ligação; mapas concorrentes; `synchronized (tokens)` |
| `ChavesReplicas` | `replicas.txt` | métodos `synchronized` |
| `ReplicaRegistry` | Estado, quota, usados, reservados de cada réplica | métodos `synchronized` |
| `HeartbeatMonitor` | Estado de uma réplica pelo tempo | protegido pelo `ReplicaRegistry` |
| `Placement` | Pontuação e escolha | sem estado |
| `Catalog` | Entradas do catálogo e gravação atómica | métodos `synchronized` |
| `Replicador` | Escritas em curso, rondas, ACK | métodos `synchronized` |
| `Lider` | Arranque, ligação entre as peças, `HB`/`INVENTARIO`, `/estado` | delega |
| `ReplicaService` | Cliente WebSocket, autenticação, HB, STORE | thread "trabalho" única; lock próprio para envios |
| `Armazem` | Ficheiros da réplica | só usado pela thread "trabalho" |

---

## 5. Protocolo e formatos (com exemplos reais)

Os exemplos são do ensaio de 27/11 (líder `LiderConsola` com `-Dtpf.selagemMs=1000` + 4 a 7 processos `ReplicaService`).

### 5.1 Mensagens

| Sentido | Mensagem |
|---|---|
| réplica → hub | `OLA;<id>;<chavePublicaB64>;<token>` (1.º registo) · `OLA;<id>` (seguintes) |
| hub → réplica | `DESAFIO;<nonceB64>` |
| réplica → hub | `PROVA;<id>;<assinaturaB64>`, assinatura Ed25519 de `"tpf-registo\|" + id + "\|" + nonceB64` |
| hub → réplica | `OK;<id>` · `ERRO;<motivo>` (extensões, D1) |
| réplica → hub | `SUB;tpf-r-<id>` · `SUB;tpf-ctl` |
| réplica → líder | `PUB;tpf-lider;HB;<id>;<usados>;<quota>` · `PUB;tpf-lider;INVENTARIO;<id>;<c1>,<c2>,…` · `PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>` |
| líder → réplica (`tpf-r-<id>`) | `STORE;<chunkId>;<hdrB64>;<binB64>` |

Tamanhos: o token tem 16 B (22 caracteres Base64url), o nonce 32 B (44 caracteres), a assinatura 64 B (88), a chave pública 44 B (60). Um `STORE` de um chunk de 69 648 B tem cerca de 93 KB (Base64 acrescenta +33 %).

### 5.2 Uma sessão, do ponto de vista da réplica `r1`

```
→ OLA;r1;MCowBQYDK2VwAyEACjZoZM3KcofUN2Ln7da0l5y2G/L2MJ9qR7xVXOigPeM=;vDXWhLPnW1ixOG7GNKEh6g
← DESAFIO;<44 caracteres>
→ PROVA;r1;<88 caracteres>
← OK;r1
→ SUB;tpf-r-r1
→ SUB;tpf-ctl
→ PUB;tpf-lider;INVENTARIO;r1;
→ PUB;tpf-lider;HB;r1;0;8388608                       (e depois de 2 em 2 s)
← STORE;467fdc79…ebc9b;MT…;<binB64>
→ PUB;tpf-lider;ACK;r1;467fdc79…ebc9b;467fdc79…ebc9b
```

### 5.3 `replicas.txt`

```
r2;MCowBQYDK2VwAyEAoXtXbM3eSWnTSU0TcBTKkxZhhh9/BKJeUawvuo5luS8=
r3;MCowBQYDK2VwAyEACFP+IghK4Oex59oZUd/sW7LZA+F4bRcJQCflimn3gIg=
r1;MCowBQYDK2VwAyEACjZoZM3KcofUN2Ln7da0l5y2G/L2MJ9qR7xVXOigPeM=
```

A ordem é a de registo (as três registaram-se no mesmo milissegundo).

### 5.4 `catalogo.txt` — `chunkId;lsnDe;lsnAte;tamanho;replicas;estado`

```
467fdc79812ae442b2119a5e50f12b722eca63b9979f1d28c1954bda103ebc9b;1;120;69648;r3,r2,r1;DURAVEL
00499d87b49db1595e3b1453d43de17cf8095f78d21777700b8dee0528a1d480;691;810;69648;r3,r4,r2;DURAVEL
1f472b3baa6660a74905947d118a4484444574a7cd2492a14dfb01ff0890e105;1081;1081;4112;r3,r2;DURAVEL
0d218f6cf7d6d91d7697563c9fdeee3bab094df377f81296566f84aae568fbfc;1082;1082;4112;r2;SELADO
```

- Linha 2: chunk da experiência 8. A 3.ª cópia (`r2`) veio da 2.ª ronda.
- Linha 3: DURAVEL **e** subreplicado (2/3).
- Linha 4: SELADO e subreplicado (1/3).

`replicas` está pela ordem dos ACK.

### 5.5 `eventos-lider.txt` (novos eventos)

```
2026-11-27T12:15:09.179Z;TOKEN;gerado validade=600000ms
2026-11-27T12:15:17.535Z;REPLICA-REGISTADA;r2
2026-11-27T12:15:17.535Z;REPLICA-LIGADA;r2 /127.0.0.1:64117
2026-11-27T12:15:17.542Z;INVENTARIO;r2 0 chunks, confirmados no catálogo=0 em falta na réplica=0 a mais na réplica=0
2026-11-27T12:15:17.546Z;ESTADO;r2 NOVA -> VIVA
2026-11-27T12:15:30.489Z;RONDA;467fdc79…ebc9b 1 escolhidas=[r3, r2, r1]
2026-11-27T12:15:30.491Z;STORE;467fdc79…ebc9b -> r3
2026-11-27T12:15:30.492Z;STORE;467fdc79…ebc9b -> r2
2026-11-27T12:15:30.492Z;STORE;467fdc79…ebc9b -> r1
2026-11-27T12:15:30.522Z;ACK;467fdc79…ebc9b r3
2026-11-27T12:15:30.526Z;ACK;467fdc79…ebc9b r2
2026-11-27T12:15:30.528Z;DURAVEL;467fdc79…ebc9b copias=2/3
2026-11-27T12:15:30.531Z;ACK;467fdc79…ebc9b r1
```

Do `STORE` ao `DURAVEL` passaram 37 ms (3 réplicas na mesma máquina). O valor do token nunca aparece nos eventos.

### 5.6 Réplica: `dados-<id>/` e `eventos-<id>.txt`

```
dados-r2/
  <chunkId>.bin        texto cifrado + tag (nome = SHA-256 do conteúdo)
  <chunkId>.hdr        1;DchchDfVtiIQlsZnUD/FDjBwJ07dFPMTHIKEYBWlD2Q=;knFtJsqvV9oNfD5P
  chave-privada.pk8    PKCS#8, só o dono
  chave-publica.x509   X.509, só o dono
  registada            marca do 1.º registo aceite (D2)
```

```
2026-11-27T12:15:17.350Z;ARRANQUE;chave=gerada usados=0 quota=8388608 chunks=0
2026-11-27T12:15:17.543Z;LIGADO;ws://localhost:8765 (1.º registo)
2026-11-27T12:15:30.518Z;STORE;467fdc79…ebc9b 69648 B usados=69648
2026-11-27T12:16:14.257Z;ARRANQUE;chave=existente usados=262208 quota=8388608 chunks=4 FALHA=hash-errado
```

---

## 6. Fluxos passo a passo

### 6.1 Primeiro registo

1. `/replica-token` (só `admin-arquivo`) → `hub.gerarToken()` guarda `token → instante` e a resposta é **efémera**.
2. A réplica arranca com o token, gera o par Ed25519 e envia `OLA;id;chave;token`.
3. O hub ([`tratarOla`](tpf-lider/src/main/java/tpf/PubSubHub.java#L286)) verifica que o id é válido e que não está registado, que o token existe, não foi usado e tem menos de 10 min, e que a chave é Ed25519 válida. Gera o nonce, responde `DESAFIO` e a ligação passa a `DESAFIADA`.
4. A réplica assina e envia `PROVA`.
5. O hub ([`tratarProva`](tpf-lider/src/main/java/tpf/PubSubHub.java#L336)) descarta o nonce, verifica que o id é igual ao do `OLA` e a assinatura com a chave recebida no `OLA`. Depois **consome o token** (atómico) e **grava `replicas.txt`** (atómico). A ligação passa a `AUTENTICADA` e o hub responde `OK`.
6. A réplica grava a marca `registada`, subscreve os seus tópicos, envia o `INVENTARIO` e o 1.º `HB`.

Qualquer falha → evento `ERRO`, `ERRO;<motivo>` para o cliente e a ligação é fechada ([`recusar`](tpf-lider/src/main/java/tpf/PubSubHub.java#L432)).

### 6.2 Religação

`OLA;id` → o hub vai buscar a chave a `replicas.txt` → `DESAFIO` com um nonce **novo** → `PROVA` verificada com essa chave → `OK`. Sem token.

### 6.3 Heartbeats e estados

- A réplica envia `HB` de 2 em 2 s.
- O líder ([`Lider.mensagemDeReplica`](tpf-lider/src/main/java/tpf/Lider.java#L138)) confirma que o id é o da ligação e chama [`onHeartbeat`](tpf-lider/src/main/java/tpf/ReplicaRegistry.java#L66): atualiza quota e usados e passa a réplica a VIVA.
- A thread "heartbeat" chama [`atualizarEstados`](tpf-lider/src/main/java/tpf/ReplicaRegistry.java#L82) de 500 em 500 ms e aplica 6 s / 10 s.
- Cada transição gera `ESTADO <id> <antigo> -> <novo>`.

### 6.4 Escrita replicada de um chunk

1. `Arquivo.selar()` grava `selados/<id>.hdr/.bin` (E2-02) e chama [`aoSelar`](tpf-lider/src/main/java/tpf/Arquivo.java#L215) → [`Replicador.novoChunk`](tpf-lider/src/main/java/tpf/Replicador.java#L100).
2. O chunk entra no catálogo como **SELADO** (gravação atómica).
3. [`ronda`](tpf-lider/src/main/java/tpf/Replicador.java#L145): `faltam = R − confirmadas` → [`reserveAndChoose(chunkId, tamanho, faltam, tentadas)`](tpf-lider/src/main/java/tpf/ReplicaRegistry.java#L101) → evento `RONDA`. Se vierem menos réplicas do que as que faltam → `SUBREPLICADO`.
4. Para cada escolhida: entra em `tentadas` e `pendentes` → `publish("tpf-r-<id>", STORE…)` → evento `STORE`.
5. Agenda-se o timeout da ronda (`ACK_TIMEOUT_MS`).
6. Na réplica ([`store`](tpf-replica/src/main/java/tpf/ReplicaService.java#L242) → [`Armazem.guardar`](tpf-replica/src/main/java/tpf/Armazem.java#L67)): já existe → ACK sem reescrever; não cabe → `QUOTA` (sem ACK); hash ≠ chunkId → recusa; senão grava `.hdr` e `.bin` (temporário + `ATOMIC_MOVE`), atualiza `usados` e **só então** envia o `ACK`.
7. Cada ACK válido → cópia no catálogo e `confirmarReserva`. Ao atingir 2 cópias → **DURAVEL**. Com 3 → a escrita termina.

### 6.5 Validação de um `ACK` ([`onAck`](tpf-lider/src/main/java/tpf/Replicador.java#L199)), por esta ordem

| # | Verificação | Se falhar |
|---|---|---|
| a | `<id>` da mensagem = **id autenticado** da ligação | `ACK-REJEITADO … id <x> diferente do da ligação` |
| b | Esta réplica **recebeu o STORE** deste chunk (está em `tentadas` de uma escrita em curso) | `… sem STORE` ou `… fora de tempo (escrita já terminada)` |
| c | `sha256` = `chunkId` | `… hash … diferente do chunkId`, e a reserva é libertada |
| d | Ainda não estava confirmada | ignorado (ACK repetido não conta duas vezes) |

A verificação (a) vem primeiro porque, se a mensagem mente sobre quem a enviou, nada do resto é de confiança.

### 6.6 Timeout e rondas (experiência 8, real)

```
12:16:18.113  RONDA 00499d87… 1 escolhidas=[r1, r3, r4]       (r1 tem a falha hash-errado)
12:16:18.132  DURAVEL 00499d87… copias=2/3                     (r3 e r4 confirmaram)
12:16:18.132  ACK-REJEITADO 00499d87… r1 hash 9d4a18e04c53… diferente do chunkId
12:16:22.117  RONDA 00499d87… 2 escolhidas=[r2]                (+4,004 s = ACK_TIMEOUT_MS; exclui r1, r3, r4)
              → catálogo: 00499d87…;691;810;69648;r3,r4,r2;DURAVEL
```

---

## 7. Mapa do código

| O quê | Onde |
|---|---|
| Constantes do sprint, `maioria`, `acksNecessarios`, tópicos | [Wire.java:40](tpf-lider/src/main/java/tpf/Wire.java#L40), [:79](tpf-lider/src/main/java/tpf/Wire.java#L79), [:84](tpf-lider/src/main/java/tpf/Wire.java#L84), [:93](tpf-lider/src/main/java/tpf/Wire.java#L93) |
| Campos `subscricoes` e `tokens` | [PubSubHub.java:98](tpf-lider/src/main/java/tpf/PubSubHub.java#L98), [:101](tpf-lider/src/main/java/tpf/PubSubHub.java#L101) |
| `gerarToken`, validar, consumir (atómico) | [PubSubHub.java:149](tpf-lider/src/main/java/tpf/PubSubHub.java#L149), [:163](tpf-lider/src/main/java/tpf/PubSubHub.java#L163), [:171](tpf-lider/src/main/java/tpf/PubSubHub.java#L171) |
| `publish` | [PubSubHub.java:184](tpf-lider/src/main/java/tpf/PubSubHub.java#L184) |
| `onOpen` / `onMessage` / máquina de estados `tratar` | [PubSubHub.java:230](tpf-lider/src/main/java/tpf/PubSubHub.java#L230), [:235](tpf-lider/src/main/java/tpf/PubSubHub.java#L235), [:256](tpf-lider/src/main/java/tpf/PubSubHub.java#L256) |
| `OLA` (1.º registo / religação / id com outra chave) | [PubSubHub.java:286](tpf-lider/src/main/java/tpf/PubSubHub.java#L286) |
| `PROVA`: nonce descartado, verificação, consumo do token, `replicas.txt` | [PubSubHub.java:336](tpf-lider/src/main/java/tpf/PubSubHub.java#L336) |
| `verificarProva` | [PubSubHub.java:391](tpf-lider/src/main/java/tpf/PubSubHub.java#L391), [Ed25519.java:52](tpf-lider/src/main/java/tpf/Ed25519.java#L52), [:64](tpf-lider/src/main/java/tpf/Ed25519.java#L64) |
| `SUB`/`PUB` autorizados, entrega ao líder com o id autenticado | [PubSubHub.java:401](tpf-lider/src/main/java/tpf/PubSubHub.java#L401), [:418](tpf-lider/src/main/java/tpf/PubSubHub.java#L418) |
| Recusar (`ERRO` + desligar) / `onClose` | [PubSubHub.java:432](tpf-lider/src/main/java/tpf/PubSubHub.java#L432), [:454](tpf-lider/src/main/java/tpf/PubSubHub.java#L454) |
| `revogar` (`/replica-remover`) | [PubSubHub.java:211](tpf-lider/src/main/java/tpf/PubSubHub.java#L211), [ChavesReplicas.java:66](tpf-lider/src/main/java/tpf/ChavesReplicas.java#L66) |
| `onHeartbeat` / `atualizarEstados` / transições | [ReplicaRegistry.java:66](tpf-lider/src/main/java/tpf/ReplicaRegistry.java#L66), [:82](tpf-lider/src/main/java/tpf/ReplicaRegistry.java#L82), [HeartbeatMonitor.java:33](tpf-lider/src/main/java/tpf/HeartbeatMonitor.java#L33), [:41](tpf-lider/src/main/java/tpf/HeartbeatMonitor.java#L41) |
| **`reserveAndChoose`** / `confirmarReserva` / `libertar` | [ReplicaRegistry.java:101](tpf-lider/src/main/java/tpf/ReplicaRegistry.java#L101), [:117](tpf-lider/src/main/java/tpf/ReplicaRegistry.java#L117), [:131](tpf-lider/src/main/java/tpf/ReplicaRegistry.java#L131) |
| `Placement.choose`, pontuação, `u` | [Placement.java:45](tpf-lider/src/main/java/tpf/Placement.java#L45), [:63](tpf-lider/src/main/java/tpf/Placement.java#L63), [:69](tpf-lider/src/main/java/tpf/Placement.java#L69) |
| Catálogo: carregar, `adicionar`, `confirmar` (regra DURAVEL), `gravarAtomico` | [Catalog.java:35](tpf-lider/src/main/java/tpf/Catalog.java#L35), [:53](tpf-lider/src/main/java/tpf/Catalog.java#L53), [:71](tpf-lider/src/main/java/tpf/Catalog.java#L71), [:75](tpf-lider/src/main/java/tpf/Catalog.java#L75), [:107](tpf-lider/src/main/java/tpf/Catalog.java#L107) |
| Formato da linha do catálogo | [EntradaCatalogo.java:47](tpf-lider/src/main/java/tpf/EntradaCatalogo.java#L47), [:51](tpf-lider/src/main/java/tpf/EntradaCatalogo.java#L51) |
| `novoChunk` → `ronda` → `expirou` → `terminar` | [Replicador.java:100](tpf-lider/src/main/java/tpf/Replicador.java#L100), [:145](tpf-lider/src/main/java/tpf/Replicador.java#L145), [:165](tpf-lider/src/main/java/tpf/Replicador.java#L165), [:181](tpf-lider/src/main/java/tpf/Replicador.java#L181) |
| **`onAck`**: id (a), STORE (b), hash (c) | [Replicador.java:199](tpf-lider/src/main/java/tpf/Replicador.java#L199), [:208](tpf-lider/src/main/java/tpf/Replicador.java#L208), [:213](tpf-lider/src/main/java/tpf/Replicador.java#L213), [:221](tpf-lider/src/main/java/tpf/Replicador.java#L221) |
| Selagem → escrita replicada | [Arquivo.java:215](tpf-lider/src/main/java/tpf/Arquivo.java#L215), [Lider.java:83](tpf-lider/src/main/java/tpf/Lider.java#L83) |
| Arranque do líder; chunks de `selados/` fora do catálogo | [Lider.java:69](tpf-lider/src/main/java/tpf/Lider.java#L69), [:106](tpf-lider/src/main/java/tpf/Lider.java#L106) |
| `HB` / `INVENTARIO` / `ACK` | [Lider.java:138](tpf-lider/src/main/java/tpf/Lider.java#L138) |
| `/estado`, `/replica-remover` | [Lider.java:213](tpf-lider/src/main/java/tpf/Lider.java#L213), [:206](tpf-lider/src/main/java/tpf/Lider.java#L206) |
| Discord: permissões, `/estado`, `/replica-token` efémero, `/replica-remover` | [LeaderBot.java:239](tpf-lider/src/main/java/tpf/LeaderBot.java#L239), [:247](tpf-lider/src/main/java/tpf/LeaderBot.java#L247), [:252](tpf-lider/src/main/java/tpf/LeaderBot.java#L252), [:294](tpf-lider/src/main/java/tpf/LeaderBot.java#L294) |
| Réplica: ligar, `OLA`, backoff, `OK` | [ReplicaService.java:157](tpf-replica/src/main/java/tpf/ReplicaService.java#L157), [:174](tpf-replica/src/main/java/tpf/ReplicaService.java#L174), [:181](tpf-replica/src/main/java/tpf/ReplicaService.java#L181), [:193](tpf-replica/src/main/java/tpf/ReplicaService.java#L193) |
| Réplica: `DESAFIO` → `PROVA`; depois de autenticada (SUB, INVENTARIO, HB) | [ReplicaService.java:223](tpf-replica/src/main/java/tpf/ReplicaService.java#L223), [:230](tpf-replica/src/main/java/tpf/ReplicaService.java#L230) |
| Réplica: `STORE` → `ACK`, HB, envios | [ReplicaService.java:242](tpf-replica/src/main/java/tpf/ReplicaService.java#L242), [:274](tpf-replica/src/main/java/tpf/ReplicaService.java#L274), [:284](tpf-replica/src/main/java/tpf/ReplicaService.java#L284), [:295](tpf-replica/src/main/java/tpf/ReplicaService.java#L295) |
| Réplica: `usados` no arranque, `guardar`, inventário, validação do chunkId | [Armazem.java:35](tpf-replica/src/main/java/tpf/Armazem.java#L35), [:67](tpf-replica/src/main/java/tpf/Armazem.java#L67), [:80](tpf-replica/src/main/java/tpf/Armazem.java#L80), [:29](tpf-replica/src/main/java/tpf/Armazem.java#L29) |
| Réplica: par Ed25519 e permissões | [ParChaves.java:35](tpf-replica/src/main/java/tpf/ParChaves.java#L35), [Ficheiros.java:45](tpf-replica/src/main/java/tpf/Ficheiros.java#L45) |

---

## 8. Concorrência

A ficha pede pelo menos quatro fontes de threads. No líder existem estas:

| Thread | O que faz | Toca em |
|---|---|---|
| JDA | comandos e mensagens do Discord | `Arquivo`, `Catalog`, `ReplicaRegistry`, `ChavesReplicas`, `PubSubHub` |
| Java-WebSocket (1 de seleção + N de trabalho) | `OLA`/`PROVA`/`SUB`/`PUB`, `HB`, `ACK`, `INVENTARIO` | `PubSubHub`, `ChavesReplicas`, `ReplicaRegistry`, `Replicador`, `Catalog` |
| "selagem" | sela por tempo | `Arquivo` → `Replicador` |
| "replicacao" | timeouts de `ACK_TIMEOUT_MS` | `Replicador` |
| "heartbeat" | `atualizarEstados` (500 ms); arranque diferido de chunks antigos | `ReplicaRegistry`, `Replicador` |
| "rajada" | `/rajada` | `Arquivo` → `Replicador` |

Estruturas partilhadas e como estão protegidas:

| Estrutura | Proteção |
|---|---|
| `Arquivo` (LSN, chunk aberto) | métodos `synchronized` (E2-02) |
| `Replicador.emCurso` (tentadas, pendentes, ronda, timeout) | métodos `synchronized` |
| `Catalog` | métodos `synchronized`, com a gravação **dentro** da secção, para nunca ficar em disco uma versão mais antiga do que outra já gravada |
| `ReplicaRegistry` (+ `HeartbeatMonitor`) | métodos `synchronized`; `reserveAndChoose` lê o espaço livre, escolhe e reserva **numa só secção** |
| `PubSubHub.subscricoes`, ligações autenticadas | `ConcurrentHashMap` + `ConcurrentHashMap.newKeySet()` |
| `PubSubHub.tokens` | `synchronized (tokens)`: verificar + remover é uma operação só |
| Estado de cada ligação (`Sessao`) | monitor da própria `Sessao`, na thread de trabalho dessa ligação. O `onClose` **não** usa esse monitor: só campos `volatile` (`id`, `fechada`) e um conjunto concorrente (`topicos`). Ver "Cuidado com os locks da biblioteca" abaixo |
| `ChavesReplicas` | métodos `synchronized` |
| `Eventos` | método `synchronized` (é uma "folha": não chama nada) |

**Ordem dos locks**, sempre no mesmo sentido:

```
Arquivo  → Replicador → { Catalog, ReplicaRegistry } → Eventos
Sessao   → Replicador → { Catalog, ReplicaRegistry } → Eventos
Sessao   → { ReplicaRegistry (HB), Catalog (INVENTARIO), ChavesReplicas, tokens } → Eventos
Sessao   → lock interno da ligação (conn.close, ao recusar)
lock interno da ligação → Eventos                              (onClose, sem a Sessao)
```

Nenhuma classe da direita chama uma da esquerda, e o `publish` não usa o lock da ligação (`send` não é `synchronized`; a fila de saída tem um lock próprio). Não há ciclos, por isso não há deadlocks.

**Cuidado com os locks da biblioteca.** A Java-WebSocket chama o `onClose` de dentro de `WebSocketImpl.closeConnection`, que é `synchronized` na ligação. Isto foi confirmado com `javap` no jar 1.6.0. Acontece, por exemplo, na thread de seleção quando o TCP fecha. Por outro lado, quando o `onMessage` recusa um cliente, chama `conn.close()`, que também é `synchronized` na ligação, já com o monitor da `Sessao`. Se o `onClose` usasse o monitor da `Sessao`, havia um ciclo:

```
thread de seleção:   lock da ligação (closeConnection) → espera pela Sessao        (onClose)
thread de trabalho:  Sessao (onMessage → recusar)      → espera pelo lock da ligação (conn.close)
```

As duas threads ficavam à espera uma da outra. Como a thread de seleção serve **todas** as ligações, o hub inteiro parava. Isto acontece, por exemplo, quando uma réplica envia uma mensagem inválida e o TCP fecha ao mesmo tempo.

Na primeira versão o `onClose` usava o monitor da `Sessao`. Foi corrigido ao rever a concorrência para este relatório: agora usa só campos `volatile` e conjuntos concorrentes. O `tratarSub` e o `tratarProva` voltam a verificar `fechada` depois de se registarem nas estruturas partilhadas, para nada ficar pendurado se o `onClose` correr entretanto. Os 81 testes continuam a passar.

**Ordem das mensagens:** a Java-WebSocket entrega sempre as mensagens de uma ligação pela **mesma** thread de trabalho, por isso `OLA → PROVA → SUB` de uma réplica chegam pela ordem em que foram enviadas. Ligações diferentes correm em paralelo.

**Exemplo de execução que falharia sem a secção única em `reserveAndChoose`.** A réplica X tem 140 KB livres e cada chunk precisa de 70 KB + 64 KB de margem:

```
selagem:  livre(X) = 140 KB ≥ 134 KB → escolhe X
JDA:      livre(X) = 140 KB ≥ 134 KB → escolhe X       (ainda ninguém reservou)
selagem:  reservados(X) += 70 KB
JDA:      reservados(X) += 70 KB    → 140 KB reservados numa réplica onde só cabia um chunk com margem
```

O teste `reserveAndChooseConcorrenteNuncaUltrapassaOEspacoLivre` põe 16 threads a reservar ao mesmo tempo numa réplica onde só cabe um chunk. Só uma consegue, e depois do ACK continua a não haver espaço para outro.

**Réplica:** as callbacks do `java.net.http.WebSocket` só juntam os fragmentos (um `STORE` chega em vários) e passam a mensagem completa à thread **"trabalho"**, que é única. `STORE`, `usados` e `Armazem` nunca são acedidos em paralelo. A thread "relogio" agenda os HB (que também saem pela "trabalho") e as religações. Os envios usam um **lock próprio** e esperam pelo fim de cada envio (o `WebSocket` do JDK não aceita dois envios sobrepostos). O atraso do backoff é protegido pelo monitor do `ReplicaService`.

---

## 9. Falhas e recuperação

| Situação | O que acontece |
|---|---|
| Uma réplica morre | O TCP fecha → `REPLICA-DESLIGADA`; sem HB → SUSPEITA (6 s) → MORTA (10 s); deixa de ser escolhida. Os STORE que tinha pendentes expiram e a ronda seguinte escolhe outras. As cópias que tinha ficam no catálogo (a reparação é no próximo sprint). |
| A réplica volta | `OLA;id` + desafio → `OK` → `INVENTARIO` (o líder regista as diferenças) → HB → VIVA. |
| A réplica cai a meio de um `STORE` | Ficou no máximo um `.tmp`, que é apagado no arranque. Não houve ACK, por isso o líder não contou a cópia. |
| O líder cai | As réplicas tentam religar com backoff (1 → 30 s). `replicas.txt` e `catalogo.txt` estão em disco, escritos atomicamente. Os tokens não usados perdem-se (D14). |
| O líder cai a meio de uma escrita | O chunk está em `selados/` e no catálogo (SELADO ou DURAVEL, com as cópias já confirmadas). As cópias em falta ficam para a reconciliação. Se caiu antes de o chunk entrar no catálogo, entra no próximo arranque (D10). |
| `ACK` perdido ou atrasado | Timeout → reserva libertada → nova ronda noutra réplica. Se o ACK chegar ainda durante a escrita, é aceite (D7). |
| A réplica responde com hash errado | `ACK-REJEITADO`, reserva libertada, a réplica fica excluída desse chunk e há nova ronda (experiência 8). |
| Rede lenta (HB atrasados) | Falso SUSPEITA/MORTA: a réplica deixa temporariamente de receber chunks novos. Basta um HB para voltar a VIVA. |
| `replicas.txt` / `catalogo.txt` corrompido à mão | O líder recusa arrancar: a leitura lança uma exceção e aparece `Arranque recusado: …`. |

---

## 10. Critérios de aceitação: como se verifica cada um

| # | Critério | Como se demonstra | Teste automático |
|---|---|---|---|
| CA1 | Token válido regista e grava `replicas.txt`; reutilizado, expirado ou com `PROVA` inválida é recusado e não regista | Experiência 1: `ERRO token inválido, já usado ou expirado id=r5` e `ERRO PROVA inválida id=r6`; `replicas.txt` sem `r5`/`r6` | `tokenValidoRegistaEGravaReplicasTxt`, `tokenReutilizadoERecusado`, `tokenExpiradoERecusado`, `tokenInventadoERecusado`, `provaComOutraChaveNaoRegistaNemConsomeOToken` |
| CA2 | Já registada volta só com `OLA;<id>`; `PROVA` repetida, outra chave ou outro id → recusa | `r1` relançada sem token → `REPLICA-LIGADA r1` | `replicaRegistadaVoltaComOlaSimples`, `repetirAProvaDeUmaLigacaoAnteriorERecusado`, `provaAssinadaParaOutroIdERecusada`, `provaComIdDiferenteDoOlaERecusada`, `idJaRegistadoComOutraChaveERecusado` |
| CA3 | Mensagens antes da `PROVA` ou `SUB`/`PUB` em `tpf-r-<outra>` desligam e registam `ERRO` | Nos testes, o cliente recebe `ERRO;…` e é desligado, e `eventos-lider.txt` fica com `ERRO;SUB antes da PROVA …` e `ERRO;SUB não autorizado em tpf-r-r2 …` | `subAntesDaProvaDesliga`, `pubAntesDoOlaDesliga`, `segundoOlaDesliga`, `provaSemDesafioDesliga`, `subscreverOTopicoDeOutraReplicaDesliga`, `publicarNoTopicoDeOutraReplicaDesliga` |
| CA4 | `/replica-token` efémero e só com `admin-arquivo` | `replica-token` está em `COMANDOS_ADMIN` (verificado antes de tudo, [LeaderBot.java:239](tpf-lider/src/main/java/tpf/LeaderBot.java#L239)); resposta com `.setEphemeral(true)` ([:252](tpf-lider/src/main/java/tpf/LeaderBot.java#L252)). No Discord: um membro sem o papel recebe "⛔ Não tens permissão" | — (precisa do Discord) |
| CA5 | VIVA/SUSPEITA/MORTA conforme os HB e visíveis em `/estado`; religação com backoff | Experiência 2 (`/estado` mostra `r1 MORTA … desligada`) e experiência 3 (`RELIGAR 1000 … 30000`) | `estadosSeguemOsHeartbeats`, `mortaNaoEEscolhidaSuspeitaSim` |
| CA6 | `reserveAndChoose` atómica: nem antes nem depois do ACK se ultrapassa o espaço livre | §8 | `reserveAndChooseConcorrenteNuncaUltrapassaOEspacoLivre`, `reservasConfirmacaoELibertacao` |
| CA7 | Colocação determinística e distribuição da experiência 5 próxima da esperada | `ExperienciaColocacao`: 39,7 % / 10,4 % para 8 MB / 2 MB (esperado 40 % / 10 %) | `escolhaDeterministicaEIndependenteDaOrdemDosCandidatos`, `distribuicaoProporcionalAoEspacoLivre` (±2 pontos percentuais para α = 0, 1, 2) |
| CA8 | Com ≥ R vivas: R réplicas distintas; DURAVEL só com `W_MIN` e maioria; subreplicado em `/estado` | Experiências 4 e 6 | `tresAcksValidosDuravelComTresCopias`, `duasReplicasDuravelESubreplicado`, `umaReplicaFicaSelado`, `duravelComDoisAcksDeTres`, `comRCincoSaoPrecisosTres` |
| CA9 | ACK só depois de gravar; hash errado ou id diferente → rejeitado | Código: `ack(...)` só é chamado depois de `guardar` devolver `GUARDADO`/`JA_EXISTIA`. Experiências 8 e 9 | `hashErradoNovaRondaColocaATerceiraCopiaNaQuarta`, `ackComIdDeOutraReplicaERejeitado`, `ackDeReplicaQueNaoRecebeuOStoreERejeitado`, `guardaComONomeDoHashEActualizaUsados` |
| CA10 | `catalogo.txt` atómico, sobrevive ao reinício, consistente com as réplicas | Depois de reiniciar: `CATALOGO 13 chunks carregados`. Script abaixo: **43 cópias confirmadas, todas presentes e com o hash certo** | `formatoDoFicheiroESobreviveAoReinicio` |
| CA11 | Nenhuma réplica tem texto em claro, a master key ou o catálogo | `Select-String` sobre os `.bin`/`.hdr` → 0 resultados; nenhum ficheiro `catalogo`/`master`/`registos` nas pastas das réplicas | — |
| CA12 | README com mensagens, N réplicas, sincronização e reflexão | [tpf-lider/README.md](tpf-lider/README.md) | — |

Verificação de CA10 e CA11 (na pasta onde estão as `dados-<id>/`):

```powershell
foreach ($l in Get-Content ..\tpf-lider\catalogo.txt) {
  $c = $l.Split(';'); $id = $c[0]
  foreach ($r in ($c[4] -split ',' | Where-Object { $_ })) {
    $f = "dados-$r\$id.bin"
    if (-not (Test-Path $f)) { "FALTA $r $id" }
    elseif ((Get-FileHash $f -Algorithm SHA256).Hash.ToLower() -ne $id) { "HASH $r $id" }
  }
}
Select-String -Path dados-*\*.bin, dados-*\*.hdr -Pattern "lorem ipsum" -SimpleMatch      # nada
Get-ChildItem dados-* -Recurse | Where-Object Name -match 'catalogo|master|registos'     # nada
```

No ensaio: nenhuma linha `FALTA`/`HASH` (43 cópias corretas) e 0 resultados nas duas procuras.

---

## 11. Testes

`mvn test` → **81 testes no líder, 0 falhas**; **8 na réplica, 0 falhas** (Maven 3.9.9, Java 25).

| Classe de teste | N.º | O que cobre |
|---|---|---|
| [PubSubHubTest](tpf-lider/src/test/java/tpf/PubSubHubTest.java) | 20 | Hub verdadeiro num porto livre, clientes `java.net.http` honestos e maliciosos: registo, token reutilizado/expirado/inventado, `PROVA` com outra chave (sem consumir o token), id com outra chave, religação, replay, assinatura para outro id, uma tentativa por desafio, mensagens fora de ordem, `SUB`/`PUB` não autorizados, encaminhamento só a subscritores, id autenticado na entrega, `revogar` |
| [ReplicadorTest](tpf-lider/src/test/java/tpf/ReplicadorTest.java) | 7 | Hub falso: 3 ACK → DURAVEL; id falso; ACK sem STORE; hash errado + 2.ª ronda na 4.ª; 2 vivas (DURAVEL 2/3); 1 viva (SELADO); timeout liberta as reservas e esgota as rondas; ACK depois do fim |
| [ReplicaRegistryTest](tpf-lider/src/test/java/tpf/ReplicaRegistryTest.java) | 5 | Estados com relógio simulado; MORTA excluída e SUSPEITA não; reservas; **16 threads em concorrência**; remover e readmitir |
| [PlacementTest](tpf-lider/src/test/java/tpf/PlacementTest.java) | 7 | `u ∈ ]0,1[`; determinismo e independência da ordem; distintas; margem e exclude; vazio; distribuição α = 0/1/2; α = 0 continua a excluir réplicas sem espaço |
| [CatalogTest](tpf-lider/src/test/java/tpf/CatalogTest.java) | 4 | `max(W_MIN, maioria)` para R = 1, 3, 5, 7; DURAVEL com 2 de 3 (e subreplicado); R = 5 precisa de 3; formato exato e reinício |
| [ArquivoTest](tpf-lider/src/test/java/tpf/ArquivoTest.java) | 14 | Os 13 do E2-02 + `cadaSelagemChamaAoSelarComOIntervaloDeLsn` |
| ChunkCryptoTest, ChunkTest | 24 | E2-02 (sem alterações) |
| [ArmazemTest](tpf-replica/src/test/java/tpf/ArmazemTest.java) | 6 | Nome = hash e `usados`; hash errado; quota (incluindo o limite exato); já existe → não reescreve; chunkId inválido (`../`); `usados` no arranque e `.tmp` apagados |
| [ParChavesTest](tpf-replica/src/test/java/tpf/ParChavesTest.java) | 2 | Gera e reutiliza o par; a `PROVA` verifica com a chave em Base64 e falha com outro id ou nonce |

---

## 12. Experiências (resultados reais)

Ensaio de 27/11 com `LiderConsola` (`-Dtpf.selagemMs=1000`) e processos `ReplicaService` reais na mesma máquina. As falhas foram introduzidas com `-Dtpf.falha=…` na réplica.

**1. Tokens e `PROVA`.** `r1`–`r4` registadas com 4 tokens diferentes. `r5` com o token já usado da `r1` e `r6` com a falha `prova-outra-chave`:

```
12:16:46.909Z;ERRO;token inválido, já usado ou expirado id=r5 /127.0.0.1:62280
12:16:46.942Z;ERRO;PROVA inválida id=r6 /127.0.0.1:62281
```

`replicas.txt` ficou só com r1–r4. O token expirado foi testado com relógio simulado (`tokenExpiradoERecusado`), para não ter de esperar 10 min. Para o ver à mão: arrancar o líder com `-Dtpf.tokenValidadeMs=5000` e usar o token depois de passarem 5 s.

**2. Matar e relançar uma réplica.**

```
12:15:43.489Z;REPLICA-DESLIGADA;r1 código=1006
12:15:49.793Z;ESTADO;r1 VIVA -> SUSPEITA          (≈ 6 s)
12:15:53.792Z;ESTADO;r1 SUSPEITA -> MORTA         (≈ 10 s)
12:16:14.320Z;REPLICA-LIGADA;r1 /127.0.0.1:62278
12:16:14.323Z;INVENTARIO;r1 4 chunks, confirmados no catálogo=4 em falta na réplica=0 a mais na réplica=0
12:16:14.324Z;ESTADO;r1 MORTA -> VIVA
```

**3. Desligar o líder** (`eventos-r2.txt`; o intervalo entre linhas é o atraso anterior):

```
12:18:13.516Z;DESLIGADO;java.net.SocketException: Connection reset
12:18:13.518Z;RELIGAR;1000
12:18:14.525Z;RELIGAR;2000 (falha a ligar: ClosedChannelException)
12:18:16.528Z;RELIGAR;4000 (…)
12:18:20.533Z;RELIGAR;8000 (…)
12:18:28.537Z;RELIGAR;16000 (…)
12:18:44.540Z;RELIGAR;30000 (…)
12:19:14.543Z;RELIGAR;30000 (…)
```

**4. 3 réplicas, `rajada 50` seguida de `rajada 400`** (450 registos, LSN 1–450) → 4 chunks, todos `DURAVEL` com 3 cópias. Nas três réplicas, `sha256sum` de cada `.bin` é igual ao nome (12/12 `ok`).

**5. Colocação** (`ExperienciaColocacao`, 10 000 chunkId, quotas 8/2/4/6 MB, sem reservas):

| α | r8 | r2 | r4 | r6 |
|---|---|---|---|---|
| 0 | 24,7 % (25) | 25,6 % (25) | 24,7 % (25) | 24,9 % (25) |
| 1 | 39,7 % (40) | 10,4 % (10) | 19,9 % (20) | 30,0 % (30) |
| 2 | 53,5 % (53,3) | 3,6 % (3,3) | 13,1 % (13,3) | 29,9 % (30) |

(Entre parênteses o esperado, `livre^α / Σ livre^α`.) Com α = 1 bate certo com os 40 % / 10 % da ficha. Com α = 2 as grandes ganham mais do que proporcionalmente. Com α = 0 a escolha é uniforme.

**6. Só 2 vivas / só 1 viva:**

```
1f472b3b…;1081;1081;4112;r3,r2;DURAVEL      SUBREPLICADO 2/3 … (fim, 3 rondas)
0d218f6c…;1082;1082;4112;r2;SELADO          /estado: SELADO 1 · DURAVEL 12 · subreplicados 2
```

**7. Quota pequena.** `r7` com 100 000 B: não cabe nenhum chunk de 69 648 B + 65 536 B de margem, e de facto não apareceu em nenhuma linha do catálogo. Para forçar o envio, o líder foi relançado com `-Dtpf.margemBytes=-1000000`. O 1.º chunk coube (ACK); os seguintes:

```
12:20:44.980Z;QUOTA;dfdedcfb… 69648 B não cabe: usados=69648 quota=100000
```

**8. Hash errado com 4 réplicas** → ver §6.6: rejeitado, DURAVEL com as outras duas, e a 2.ª ronda pôs a 3.ª cópia na 4.ª réplica.

**9. ACK com o id de outra réplica** (`-Dtpf.falha=id-falso:r2` na `r1`):

```
12:16:50.252Z;ACK-REJEITADO;7c42f3e7… r1 id r2 diferente do da ligação
```

---

## 13. Perguntas prováveis na apresentação

As oito questões de reflexão estão respondidas por extenso no [README](tpf-lider/README.md#questões-de-reflexão). Em versão curta, para dizer em voz alta:

1. **Token + Ed25519?** O token **autoriza** (decisão do administrador); o Ed25519 **autentica** (sem segredo partilhado). Sem token, qualquer pessoa gerava chaves e entrava. Intercetado nos 10 min: o atacante regista **uma** réplica sua com um id livre. A legítima é recusada (token já usado), o que torna o problema visível, e resolve-se com `/replica-remover`. Não dá para tomar o lugar de uma réplica já registada.
2. **Porquê assinar o id e o prefixo?** O id prende a prova à identidade (a mesma assinatura não serve para outro id). O prefixo separa o domínio (uma assinatura feita para outro fim nunca vale como registo). O nonce impede repetir provas antigas.
3. **Escolha e reserva juntas?** Senão duas threads veem o mesmo espaço livre e escolhem a mesma réplica (exemplo no §8).
4. **`W_MIN` e maioria?** A maioria escala com R (3 com R = 5); o `W_MIN` garante um mínimo absoluto para R pequenos. W = 1: uma só cópia declarada segura, que se perde com uma falha. Exigir R: latência da réplica mais lenta e nenhuma escrita durável se uma réplica falhar.
5. **Porque não há problema de consistência?** Chunks imutáveis e identificados pelo hash (duas cópias com o mesmo id são iguais) e um só escritor. A maioria mede durabilidade, não decide entre versões.
6. **α?** O peso é `livre^α`. Com α = 0 a escolha é uniforme, mas o espaço livre continua a filtrar (`livre ≥ tamanho + margem`).
7. **ACK só depois do `ATOMIC_MOVE`?** O ACK é uma promessa usada para declarar DURAVEL. Uma queda entre o ACK e a gravação deixava o catálogo a contar uma cópia inexistente ou truncada.
8. **Id autenticado vs id no ACK?** O campo é texto que qualquer réplica escreve. Só a ligação passou pelo desafio-resposta.

**Outras perguntas prováveis:**

**O `/registar` espera pela replicação?**
Não. A resposta ao utilizador sai depois do `fsync` de `registos.log` (E2-02), que já garante que o registo não se perde se o líder cair. A replicação acontece depois de o chunk ser selado e protege contra a perda do disco do líder.

**Porque é que SUSPEITA ainda é candidata?**
Pode ser só um atraso de rede. Se a réplica não responder, o timeout do ACK resolve: liberta a reserva e passa a outra réplica. Excluir já em SUSPEITA subreplicaria chunks por falsos alarmes.

**Porque é que o token só é consumido depois da `PROVA`?**
Para que um registo só aconteça com a posse da chave provada, e para que uma tentativa falhada (chave errada, ligação que cai) não gaste o token. O consumo é atómico, por isso o mesmo token nunca regista duas réplicas.

**Porque é que o nonce é descartado depois de uma tentativa?**
Senão quem não tem a chave podia ir tentando assinaturas sobre o mesmo desafio. Uma tentativa por ligação e um nonce novo em cada ligação.

**Porque é que a colocação é determinística? Para que serve?**
Não é preciso guardar uma tabela de colocação, a escolha é reproduzível (testes e diagnóstico) e, quando entra ou sai uma réplica, só mudam os chunks dessa réplica. É isto que a reconciliação do próximo sprint vai aproveitar.

**Porquê `livre^α / -ln(u)` e não `livre · u`?**
Com `-ln(u)` (exponencial) a probabilidade de ser a primeira é **exatamente** proporcional ao peso. Com `w·u` não é: uma réplica com o dobro do espaço não ganha o dobro das vezes.

**Porque é que a réplica valida o chunkId com uma expressão regular?**
O chunkId vira nome de ficheiro. Um `STORE` com `../../algo` escreveria fora de `dados-<id>/` (path traversal). Só são aceites 64 caracteres hexadecimais.

**Porque é que o `.hdr` é gravado antes do `.bin`?**
Para nunca existir um `.bin` sem o seu `.hdr`. Um `.hdr` órfão é inofensivo; um `.bin` sem cabeçalho é ilegível.

**O que é que a réplica fica a saber?**
Nada do conteúdo: só texto cifrado e o `.hdr` (versão da chave, salt e nonce, que não são segredos). A chave de cada chunk deriva da `master.key`, que só o líder tem.

**Uma réplica pode mentir?**
Pode dizer `ACK` sem guardar, ou mentir nos `usados`/`quota` do HB. Hoje o líder confia no hash que ela envia. Os desafios de posse (`POSSE?`) do próximo sprint servem para apanhar isto. O que já não consegue é fazer-se passar por outra réplica.

**Porque é que o catálogo é reescrito inteiro a cada alteração?**
É a forma mais simples de ser atómico (temporário + rename). Custa O(n) por alteração, o que é aceitável para milhares de chunks; para mais, usar-se-ia um log de alterações com compactação.

**Que deadlock podia haver no hub e como se evitou?**
A biblioteca chama o `onClose` com o lock interno da ligação, e o `onMessage` chama `conn.close()` (que precisa desse lock) com o monitor da `Sessao`. Se o `onClose` também usasse a `Sessao`, as duas threads ficavam à espera uma da outra e a thread de seleção, que serve todas as ligações, parava. O `onClose` não usa a `Sessao`: só `volatile` e estruturas concorrentes (§8).

**Porque é que o hub corre no processo do líder?**
O líder é o único consumidor de `tpf-lider` e o único que publica `STORE`. No mesmo processo, a entrega ao líder é uma chamada de método (sem rede, sem segunda autenticação), e o hub sabe com certeza qual o id autenticado de cada mensagem.

---

## 14. Limitações que se mantêm

- **Sem TLS (`ws://`).** O tráfego vai em claro na rede. Os chunks já vão cifrados, mas o **token** do 1.º registo pode ser intercetado. Em produção usar-se-ia `wss://`.
- **Confiança nas réplicas.** O líder aceita o hash que a réplica declara no ACK e os `usados`/`quota` do HB. Os desafios de posse são o próximo sprint.
- **Sem reparação.** Chunks com menos de R cópias (réplica morta, rondas esgotadas, líder que caiu a meio) não são reparados, e os ACK que chegam depois do fim da escrita deixam cópias órfãs. Isto é a reconciliação, fora do âmbito deste sprint.
- **Tokens só em memória:** um reinício do líder invalida-os.
- **Backoff sem aleatoriedade (jitter):** réplicas que caíram ao mesmo tempo voltam a tentar ao mesmo tempo.
- **Catálogo reescrito inteiro a cada alteração** (O(n)).
- **Base64 no `STORE`:** +33 % de bytes na rede.
- **Paragem do líder:** o último chunk é selado e o `STORE` sai, mas o hub fecha logo a seguir. Os ACK podem não chegar e o chunk fica SELADO até à reconciliação.
- **`/estado`** é cortado a ~1900 caracteres (limite de 2000 do Discord).
- `/config` e `/recuperar` continuam provisórios, como pede a ficha.

---

## 15. Resumo de uma página

- **Registo:** `/replica-token` (admin, efémero, 10 min, uso único) → `OLA;id;chave;token` → `DESAFIO;nonce` (32 B novos) → `PROVA` = Ed25519 de `"tpf-registo|id|nonce"` → token consumido e `replicas.txt` gravado **só depois** da prova → `OK`. Seguintes: `OLA;id` + desafio.
- **Hub:** `NOVA → DESAFIADA → AUTENTICADA`; qualquer mensagem fora de ordem ou tópico alheio → `ERRO` e desliga. Subscreve só `tpf-r-<id>` e `tpf-ctl`, publica só em `tpf-lider`, e cada `PUB` chega ao líder com o **id autenticado**.
- **Heartbeats:** de 2 em 2 s com `usados;quota`; 6 s → SUSPEITA, 10 s → MORTA (excluída); religação com backoff 1 → 30 s.
- **Colocação:** candidatas não MORTA com `livre ≥ tamanho + 64 KB`, pontuação `livre^α / -ln(u)`, `u` dos 53 bits de `SHA-256(chunkId|replicaId)`. Determinística e proporcional ao espaço livre (39,7 % / 10,4 % medidos para 8 / 2 MB).
- **Reservas:** escolher e reservar numa secção sincronizada; ACK → reservado passa a usado; timeout → libertado.
- **Escrita:** SELADO no catálogo → `STORE` às R = 3 → a réplica grava (atómico) e **só depois** responde `ACK` → ACK válido se id = ligação, recebeu o STORE e hash = chunkId → **DURAVEL** com `max(W_MIN, ⌊R/2⌋+1)` = 2 → sem R cópias em 4 s, nova ronda excluindo as tentadas (até 3 rondas, mesmo depois de DURAVEL).
- **Catálogo:** `chunkId;lsnDe;lsnAte;tamanho;replicas;estado`, reescrito atomicamente e carregado no arranque. Subreplicado = menos de R cópias (derivado, não é um estado).
- **Prova:** 81 + 8 testes JUnit, 9 experiências com processos reais e 43/43 cópias do catálogo conferidas nas réplicas, sem texto em claro.

**Glossário:** hub – intermediário pub/sub · tópico – canal lógico de mensagens · token – autorização de uso único · nonce – valor aleatório usado uma vez · desafio-resposta – provar a posse de uma chave assinando um nonce · Ed25519 – esquema de assinatura com curvas elípticas · X.509 / PKCS#8 – formatos de chave pública / privada · heartbeat – sinal periódico de vida · HRW – rendezvous hashing (*highest random weight*) · reserva – espaço prometido a um STORE ainda sem ACK · W – n.º de confirmações para durável · subreplicado – menos de R cópias · ATOMIC_MOVE – rename atómico · backoff exponencial – intervalos de nova tentativa que duplicam até um máximo.
