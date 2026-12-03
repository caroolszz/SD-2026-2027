# tpf-lider (Sprint E2-03)

Líder do arquivo distribuído (SD 2026/2027): bot Discord em Java 25 com JDA, mais um hub pub/sub WebSocket no mesmo processo.

- **E2-01:** comandos com respostas provisórias.
- **E2-02:** caminho de escrita local (LSN, `registos.log` com fsync, chunks selados e cifrados em `selados/`).
- **E2-03:** hub `PubSubHub`, registo e autenticação Ed25519 das réplicas, heartbeats, colocação por rendezvous hashing ponderado, `STORE`/`ACK` com R = 3 e o catálogo `catalogo.txt`.

`/config` e `/recuperar` mantêm a resposta provisória. O projeto da réplica está em [../tpf-replica](../tpf-replica).

## Arrancar

```powershell
copy bot.properties.example bot.properties     # token e guild.id (ou DISCORD_TOKEN / DISCORD_GUILD_ID)
mvn compile exec:java                          # líder + Discord + hub em ws://0.0.0.0:8765
```

Sem Discord, o mesmo líder pode ser comandado pela consola (usa os mesmos métodos que o bot):

```powershell
mvn -q compile exec:java "-Dexec.mainClass=tpf.LiderConsola" "-Dtpf.dir=dados-lider"
# comandos: token | estado | registar <texto> | rajada <n> [ms] | remover <id> | sair
```

## Lançar N réplicas

Cada réplica precisa de um token gerado com `/replica-token`. A resposta é efémera, por isso só o administrador a vê, e é ele que entrega o token à mão a quem arranca a réplica. O token só é preciso no 1.º registo.

```powershell
cd ..\tpf-replica
mvn -q compile
# 1.º arranque de cada réplica (um token diferente para cada uma):
java -cp target/classes tpf.ReplicaService r1 ws://localhost:8765 8388608 <token1>
java -cp target/classes tpf.ReplicaService r2 ws://localhost:8765 8388608 <token2>
java -cp target/classes tpf.ReplicaService r3 ws://localhost:8765 8388608 <token3>
# arranques seguintes: sem token
java -cp target/classes tpf.ReplicaService r1 ws://localhost:8765 8388608
```

Cada réplica corre num terminal próprio, ou em segundo plano com `Start-Process java -ArgumentList ...`. Os dados ficam em `dados-<id>/` e os eventos em `eventos-<id>.txt`, na pasta onde a réplica é lançada (`-Dtpf.dir` para mudar).

## Parâmetros (`-Dtpf.*`, classe `Wire`)

| Propriedade | Constante | Valor |
|---|---|---|
| `tpf.porto` | `PORTO` | 8765 |
| `tpf.periodoHbMs` | `PERIODO_HB_MS` | 2000 |
| `tpf.suspeitaMs` | `SUSPEITA_MS` | 6000 (3 HB em falta) |
| `tpf.mortaMs` | `MORTA_MS` | 10000 (5 HB em falta) |
| `tpf.tokenValidadeMs` | `TOKEN_VALIDADE_MS` | 600000 (10 min) |
| `tpf.r` | `R` | 3 |
| `tpf.wMin` | `W_MIN` | 2 |
| `tpf.ackTimeoutMs` | `ACK_TIMEOUT_MS` | 4000 |
| `tpf.maxRondas` | `MAX_RONDAS` | 3 (no total, incluindo a 1.ª) |
| `tpf.margemBytes` | `MARGEM_BYTES` | 65536 |
| `tpf.alfa` | `ALFA` | 1.0 |
| `tpf.backoffMinMs` / `tpf.backoffMaxMs` | `BACKOFF_MIN_MS` / `BACKOFF_MAX_MS` | 1000 / 30000 |

Mantêm-se os do E2-02: `tpf.chunkMaxBytes`, `tpf.padBytes`, `tpf.selagemMs`, `tpf.dir`, `tpf.rajadaBytes`.

A maioria não é uma constante. Calcula-se como `Wire.maioria(r) = ⌊r/2⌋+1`, e `Wire.acksNecessarios(r, wMin) = max(W_MIN, ⌊R/2⌋+1)` dá 2 com R = 3 e 3 com R = 5.

## Formato das mensagens

Texto, campos separados por `;`, binários em Base64. Ids de réplica: `[A-Za-z0-9_-]{1,64}`. Tokens em Base64url, sem `;`.

**Registo e autenticação** (estado da ligação `NOVA → DESAFIADA → AUTENTICADA`):

| Sentido | Mensagem | Notas |
|---|---|---|
| réplica → hub | `OLA;<id>;<chavePublicaB64>;<token>` | 1.º registo. Chave em X.509 |
| réplica → hub | `OLA;<id>` | ligações seguintes |
| hub → réplica | `DESAFIO;<nonceB64>` | 32 bytes de `SecureRandom`, novos em cada ligação |
| réplica → hub | `PROVA;<id>;<assinaturaB64>` | Ed25519 sobre `"tpf-registo\|" + id + "\|" + nonceB64` (UTF-8) |
| hub → réplica | `OK;<id>` | **extensão**: diz à réplica que está autenticada |
| hub → réplica | `ERRO;<motivo>` | **extensão**: enviado antes de desligar |
| réplica → hub | `SUB;<topico>` | só `tpf-r-<o seu id>` e `tpf-ctl` |
| réplica → hub | `PUB;<topico>;<mensagem>` | só `tpf-lider` |

**Tópicos e mensagens de dados**

| Tópico | Mensagem | Sentido |
|---|---|---|
| `tpf-r-<id>` | `STORE;<chunkId>;<hdrB64>;<binB64>` | líder → réplica `<id>` (o hub envia a mensagem tal como está) |
| `tpf-lider` | `HB;<id>;<usados>;<quota>` | réplica → líder, a cada `PERIODO_HB_MS` |
| `tpf-lider` | `INVENTARIO;<id>;<chunkId1>,<chunkId2>,...` | réplica → líder, após cada ligação |
| `tpf-lider` | `ACK;<id>;<chunkId>;<sha256>` | réplica → líder, depois de gravar |
| `tpf-ctl` | (nada neste sprint) | difusão, a partir do próximo sprint |

`hdrB64` é o conteúdo exato do `.hdr` do líder (`keyVersion;Base64(salt);Base64(nonce)\n`). `binB64` é o `.bin` (texto cifrado + tag GCM).

## Ficheiros do líder

```
replicas.txt       id;chavePublicaB64                                  (reescrito atomicamente)
catalogo.txt       chunkId;lsnDe;lsnAte;tamanho;replicas;estado        (reescrito atomicamente a cada alteração)
eventos-lider.txt  instante;evento;detalhe
master.key, registos.log, selados/                                      (E2-02)
```

Exemplo de `catalogo.txt`:

```
467fdc79...ebc9b;1;120;69648;r3,r2,r1;DURAVEL
1f472b3b...0e105;1081;1081;4112;r3,r2;DURAVEL      ← DURAVEL e subreplicado (2/3)
0d218f6c...8fbfc;1082;1082;4112;r2;SELADO          ← SELADO e subreplicado (1/3)
```

`tamanho` é o tamanho do `.bin`. `replicas` são as réplicas com ACK válido. "Subreplicado" (menos de R cópias) não é um estado: é derivado do número de cópias.

Eventos novos: `STORE <chunkId> -> <id>`, `ACK <chunkId> <id>`, `ACK-REJEITADO <chunkId> <id> <motivo>`, `DURAVEL <chunkId>`, `SUBREPLICADO <chunkId> <n>/<R>`, `RONDA <chunkId> <k>`, `ESTADO <id> <antigo> -> <novo>`, `ERRO ...`, `REPLICA-REGISTADA/LIGADA/DESLIGADA/REMOVIDA`, `INVENTARIO`, `TOKEN` (sem o valor do token).

## Classes novas

| Classe | Papel |
|---|---|
| `PubSubHub` | `extends WebSocketServer`: estados da ligação, tokens, `verificarProva`, `subscricoes`, `publish`, entrega de `tpf-lider` ao líder com o id autenticado |
| `ChavesReplicas` | `replicas.txt` |
| `Ed25519` | `KeyPairGenerator`/`Signature`/`KeyFactory` com `"Ed25519"`, `X509EncodedKeySpec`, `PKCS8EncodedKeySpec` |
| `HeartbeatMonitor` | estado VIVA/SUSPEITA/MORTA de uma réplica, pelo tempo desde o último HB |
| `ReplicaRegistry` | estado, quota, usados, reservados; `onHeartbeat`, `atualizarEstados`, `reserveAndChoose`, `confirmarReserva`, `libertar` |
| `Placement` | `choose(chunkId, tamanho, count, vivas, exclude)`: pontuação `livre^ALFA / -ln(u)` |
| `Catalog`, `EntradaCatalogo` | `adicionar`, `confirmar`, `copias`, `gravarAtomico`; carregado no arranque |
| `Replicador` | caminho de escrita replicada: rondas, validação dos ACK, `ACK_TIMEOUT_MS`, `MAX_RONDAS` |
| `Lider` | junta tudo, sem Discord. `LeaderBot` e `LiderConsola` só chamam os seus métodos |
| `ExperienciaColocacao` | experiência 5 |

## Comandos

| Comando | Acesso | E2-03 |
|---|---|---|
| `/replica-token` | `admin-arquivo` | token de uso único, 10 min, **resposta efémera** |
| `/replica-remover <id>` | `admin-arquivo` | revoga a chave (sai de `replicas.txt`), desliga a réplica e exclui-a da colocação |
| `/estado` | todos | por réplica: estado, `usados`/`quota`, n.º de chunks no catálogo. No total: SELADO, DURAVEL, subreplicados |
| `/registar`, `/rajada`, `#arquivo` | (E2-02) | o chunk selado segue agora para as réplicas |

## Concorrência

| Estrutura partilhada | Threads que lhe mexem | Sincronização |
|---|---|---|
| `Arquivo` (LSN, chunk aberto) | JDA, "rajada", "selagem" | métodos `synchronized` (E2-02) |
| `Replicador.emCurso` (escritas em curso: tentadas, pendentes, ronda) | a thread que sela, WebSocket (ACK), "replicacao" (timeouts) | métodos `synchronized` no Replicador |
| `Catalog` | Replicador (sela/ACK), JDA (`/estado`), arranque | métodos `synchronized`; a gravação atómica é feita dentro da mesma secção |
| `ReplicaRegistry` | WebSocket (HB, ACK), Replicador, "heartbeat", JDA | métodos `synchronized`; `reserveAndChoose` escolhe e reserva numa só secção |
| `PubSubHub.subscricoes`, ligações autenticadas | WebSocket, Replicador (`publish`), JDA (`revogar`) | `ConcurrentHashMap` e conjuntos concorrentes |
| `PubSubHub.tokens` | JDA (`gerarToken`), WebSocket (validar/consumir) | `synchronized (tokens)`: verificar e consumir é uma só operação |
| Estado de cada ligação (`Sessao`) | thread de trabalho dessa ligação, `onClose` | monitor da própria `Sessao`. O `onClose` **não** o usa: é chamado com o lock interno da ligação, e usar a `Sessao` criava um ciclo com o `conn.close()` do `onMessage`. Só lê campos `volatile` e um conjunto concorrente |
| `ChavesReplicas` | WebSocket (registo), JDA (`/replica-remover`, `/estado`) | métodos `synchronized` |

As threads são: os eventos da JDA, as callbacks do WebSocket (uma thread de seleção e várias de trabalho; cada ligação usa sempre a mesma, por isso as suas mensagens chegam por ordem), o temporizador "selagem", o temporizador "heartbeat" (aplica SUSPEITA/MORTA a cada 500 ms) e o temporizador "replicacao" (`ACK_TIMEOUT_MS`).

**Ordem dos locks:** `Arquivo → Replicador → {Catalog, ReplicaRegistry}`, `Sessao → Replicador` e `Sessao → lock interno da ligação` (o `conn.close()` ao recusar). O Catalog e o ReplicaRegistry não chamam ninguém, e o `publish` não usa o lock da ligação (`send` usa um lock próprio da fila de saída).

A Java-WebSocket chama o `onClose` com o lock interno da ligação (`WebSocketImpl.closeConnection` é `synchronized`). Por isso o `onClose` não usa o monitor da `Sessao`, senão havia o ciclo `ligação → Sessao` contra `Sessao → ligação`. Sem ciclos não há deadlocks. Os detalhes estão no [relatório](../relatorio.md#8-concorrência).

## Decisões em pontos que a ficha deixa em aberto

- **`OK` e `ERRO`** do hub não estão na ficha. O `OK` diz à réplica quando pode subscrever e quando a ligação "foi bem-sucedida" (o que repõe o backoff a 1 s). O `ERRO` explica a recusa antes de desligar.
- Se uma réplica já registada voltar a mandar `OLA` com chave e token, é aceite como uma religação **se a chave for a mesma**. Com outra chave é recusada. A réplica guarda a marca `dados-<id>/registada` e, a partir daí, envia só `OLA;<id>`.
- Se a mesma réplica abrir uma segunda ligação autenticada, a antiga é fechada (a nova ganha).
- O token é verificado logo no `OLA` (para falhar cedo), mas só é **consumido** depois da `PROVA` válida, e de novo de forma atómica.
- **`MAX_RONDAS` conta todas as rondas**, incluindo a 1.ª. Uma ronda sem candidatos também espera `ACK_TIMEOUT_MS`, porque pode aparecer uma réplica entretanto.
- Um ACK com hash errado liberta logo a reserva dessa réplica. A réplica fica nas "tentadas" e não volta a ser escolhida para esse chunk.
- Um ACK válido de uma ronda já expirada é aceite enquanto a escrita estiver em curso (conta só nos `usados`, porque a reserva já foi libertada). Depois de a escrita terminar é rejeitado com o motivo `fora de tempo`, e essa cópia órfã fica para a reconciliação.
- **No arranque**, os chunks de `selados/` que não estão no catálogo (por exemplo, selados no E2-02) entram como SELADO e são replicados ao fim de `MORTA_MS`, para dar tempo às réplicas de voltar a ligar. Os que já estão no catálogo com menos de R cópias ficam para a reconciliação do próximo sprint.
- O líder valida também que o `<id>` de `HB` e `INVENTARIO` é o da ligação. O `INVENTARIO` só é registado (com as diferenças face ao catálogo). Reparar essas diferenças é para o próximo sprint.
- Os tokens só existem em memória: reiniciar o líder invalida os tokens que ainda não foram usados.

## Testes e experiências

```powershell
mvn test        # 81 testes: PubSubHub (20), Replicador (7), ReplicaRegistry (5), Placement (7), Catalog (4) + E2-02
mvn -q compile exec:java "-Dexec.mainClass=tpf.ExperienciaColocacao" "-Dexec.args=10000"
```

Resultados obtidos (líder `LiderConsola` + processos `ReplicaService` reais):

| # | Como | Resultado |
|---|---|---|
| 1 | token reutilizado; token expirado (`PubSubHubTest`, relógio simulado); réplica com `-Dtpf.falha=prova-outra-chave` | `ERRO token inválido, já usado ou expirado` / `ERRO PROVA inválida`; nada é gravado em `replicas.txt` e o token não é consumido |
| 2 | matar `r1` | `VIVA -> SUSPEITA` ao fim de ~6 s e `SUSPEITA -> MORTA` ao fim de ~10 s. Relançada: `MORTA -> VIVA` e `INVENTARIO r1 4 chunks; confirmados no catálogo=4` |
| 3 | matar o líder | `eventos-r2.txt`: `RELIGAR 1000, 2000, 4000, 8000, 16000, 30000, 30000` |
| 4 | 3 réplicas, `rajada 50` e `rajada 400` | todos os chunks `DURAVEL` com 3 cópias, e `sha256sum` de cada `.bin` igual ao nome, nas 3 réplicas |
| 5 | `ExperienciaColocacao`, 10 000 chunkId | α=1: 39,7 / 10,4 / 19,9 / 30,0 % (esperado 40/10/20/30). α=0: ~25 % cada. α=2: 53,5 / 3,6 / 13,1 / 29,9 % (esperado 53,3/3,3/13,3/30) |
| 6 | só 2 vivas / só 1 viva | `DURAVEL` com `r3,r2` e `SUBREPLICADO 2/3` / `SELADO` com `r2` e `SUBREPLICADO 1/3` |
| 7 | réplica com quota de 100 000 B | nunca escolhida. Com `-Dtpf.margemBytes=-1000000` no líder (para forçar o envio), regista `QUOTA ... não cabe` e não envia ACK |
| 8 | 4 réplicas, uma com `-Dtpf.falha=hash-errado` | `ACK-REJEITADO ... hash ... diferente do chunkId`, `DURAVEL copias=2/3` e depois `RONDA ... 2 escolhidas=[r2]`: terceira cópia na 4.ª réplica |
| 9 | réplica com `-Dtpf.falha=id-falso:r2` | `ACK-REJEITADO ... r1 id r2 diferente do da ligação` |

Nas pastas das réplicas só existem `.bin`, `.hdr`, as chaves Ed25519 e a marca `registada`. Uma procura por texto dos registos e pelos bytes da `master.key` não encontra nada.

## Questões de reflexão

**1. Porque é que o token é necessário, se a réplica já se autentica com Ed25519? E se for intercetado?**
O Ed25519 prova que quem liga tem a chave privada correspondente a uma chave pública, mas não diz se essa chave merece confiança. Qualquer pessoa pode gerar um par de chaves. Sem token, qualquer máquina podia registar-se como réplica, receber chunks (ataque Sybil) e ocupar posições na colocação. O token é a **autorização** do administrador, passada por um canal à parte (entregue à mão). O Ed25519 faz a **autenticação** das ligações seguintes, sem segredos partilhados. Se um token for intercetado durante os 10 minutos de validade, quem o tiver pode registar a sua própria chave com um id ainda livre, antes da réplica legítima. Como o token é de uso único, a réplica legítima é então recusada, o que torna o problema visível. Não dá para usar o token para se fazer passar por uma réplica já registada: o id fica preso à chave que lá estava. O estrago fica limitado a uma réplica falsa, que o administrador remove com `/replica-remover`. A janela curta e o uso único reduzem a exposição.

**2. Porque é que a réplica assina o `id` e um prefixo juntamente com o nonce?**
O `id` prende a assinatura à identidade que é reclamada. Se só o nonce fosse assinado, a mesma assinatura servia para qualquer `id` com a mesma chave. Pior: uma assinatura obtida noutro contexto sobre o mesmo nonce podia ser apresentada como `PROVA` de outro `id` (o teste `provaAssinadaParaOutroIdERecusada` mostra isto). O prefixo `tpf-registo|` faz a separação de domínio: a chave nunca assina, para este fim, bytes que possam ter outro significado. Se a mesma chave assinar outras coisas noutro protocolo, ou se um atacante conseguir que a réplica assine um "nonce" escolhido por ele, essa assinatura não serve como prova de registo. O nonce novo em cada ligação impede repetir uma `PROVA` antiga.

**3. Porque é que a escolha e a reserva têm de estar na mesma secção sincronizada?**
Porque ler o espaço livre e reservá-lo é uma operação de verificar-e-agir. Exemplo sem sincronização: a réplica X tem 140 KB livres e cada chunk tem 70 KB + margem de 64 KB. A thread de selagem sela o chunk A e calcula livre(X) = 140 KB, logo X cabe. Antes de reservar, uma thread JDA sela o chunk B e também lê 140 KB, e X também cabe. As duas escolhem X, as duas somam 70 KB às reservas, e X fica com 140 KB reservados quando só cabia um chunk com margem. A réplica recusa um dos `STORE` com `QUOTA`, ou fica sem margem. Com escolha e reserva na mesma secção, a segunda thread já vê o espaço livre com a reserva de A descontada (teste `reserveAndChooseConcorrenteNuncaUltrapassaOEspacoLivre`, com 16 threads).

**4. Porque é que a durabilidade exige `W_MIN` e também a maioria de R? O que muda com R = 5? Que risco há com W = 1? Que custo teria exigir R?**
A maioria garante uma fração das cópias: com R = 5 são precisas 3, e isso cresce com R. O `W_MIN` garante um número absoluto: mesmo com R = 1 ou R = 2 (com `/config r`), "durável" nunca quer dizer "uma só cópia". Com R = 3 dá `max(2, 2) = 2`; com R = 5 dá `max(2, 3) = 3`, e o chunk sobrevive a mais falhas antes de ser confirmado. Com W = 1, um chunk é dado como durável com uma única cópia, e basta perder essa réplica (ou o disco dela) antes de as outras cópias chegarem para o chunk se perder, embora o sistema o tivesse declarado seguro. Exigir R confirmações dava a máxima segurança, mas a latência passava a ser a da réplica **mais lenta**, e bastava uma réplica em baixo ou cheia para nenhum chunk chegar a DURAVEL (disponibilidade de escrita pior). Exigir a maioria tolera ⌊R/2⌋ réplicas lentas ou falhadas, e as rondas seguintes completam as R cópias em segundo plano.

**5. Porque é que aqui não há o problema de consistência que o quórum resolve com vários escritores?**
O quórum de maioria serve para que duas escritas concorrentes **sobre o mesmo valor** se intersetem e uma leitura veja sempre a última. Aqui não há valores que mudem. Cada chunk é imutável e identificado pelo SHA-256 do seu conteúdo, por isso duas cópias com o mesmo id são, por construção, iguais (e verificáveis). Há um único escritor, o líder, que decide a ordem (LSN) e a colocação, por isso não há escritas concorrentes nem versões em conflito para reconciliar. Uma réplica tem o chunk certo ou não o tem. A maioria aqui é só uma medida de **durabilidade** (quantas cópias sobrevivem a falhas), não de consistência.

**6. Qual é o efeito de α? Com α = 0 o espaço livre ainda influencia a escolha?**
O peso de cada réplica é `livre^α`, e a probabilidade de ser a primeira escolha é proporcional a esse peso. Com α = 1 é proporcional ao espaço livre (40/10/20/30 %). Com α > 1 as réplicas grandes são favorecidas mais do que proporcionalmente (α = 2 dá 53/3/13/30 %), e o espaço livre equilibra-se mais depressa mas a carga concentra-se. Com α = 0 todos os pesos valem 1 e a escolha é uniforme entre os candidatos (~25 % cada). Mesmo assim, o espaço livre continua a contar através do **filtro** `livre >= tamanho + MARGEM_BYTES`: uma réplica sem espaço nunca é escolhida, com qualquer α (teste `comAlfaZeroUmaReplicaSemEspacoContinuaExcluida`). E como o espaço livre muda com as reservas, também muda o conjunto de candidatos.

**7. Porque é que a réplica só pode enviar `ACK` depois de gravar com `ATOMIC_MOVE`?**
O `ACK` é uma promessa ("tenho este chunk em disco") e o líder usa-a para declarar o chunk DURAVEL e para deixar de insistir. Se o ACK saísse antes de os ficheiros estarem completos, uma queda da réplica nesse intervalo deixava o catálogo a contar uma cópia que não existe (ou que está meio escrita), e a durabilidade anunciada seria falsa. O temporário + fsync + `ATOMIC_MOVE` garante que, depois de uma queda, existe o ficheiro inteiro ou não existe nenhum, nunca um `.bin` truncado com o nome certo. O nome também é uma afirmação: `<sha256>.bin` tem de ter esse hash. Por isso o `.hdr` vai primeiro: nunca há um `.bin` sem `.hdr`.

**8. Porque é que o líder usa o id autenticado da ligação e não o `<id>` escrito no `ACK`?**
O `<id>` dentro da mensagem é só texto, e qualquer réplica autenticada pode escrever lá o que quiser. A única identidade provada é a da ligação, que passou pelo desafio-resposta Ed25519. Se o líder confiasse no campo, uma réplica maliciosa ou avariada podia confirmar cópias em nome de outras (experiência 9) e fazer o líder declarar DURAVEL um chunk que só ela tem, ou apagar a contabilidade das reservas de outra réplica. Por isso o hub entrega cada `PUB;tpf-lider` com o id autenticado, e o líder rejeita o ACK quando os dois não coincidem.
