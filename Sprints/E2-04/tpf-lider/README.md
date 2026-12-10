# tpf-lider (Sprint E2-04)

Líder do arquivo distribuído (SD 2026/2027): bot Discord em Java (JDA) com o hub pub/sub WebSocket no mesmo processo. O projeto da réplica está em [../tpf-replica](../tpf-replica).

- **E2-01:** comandos com respostas provisórias.
- **E2-02:** caminho de escrita local (LSN, `registos.log` com fsync, chunks selados e cifrados em `selados/`).
- **E2-03:** hub `PubSubHub`, autenticação Ed25519, heartbeats, colocação HRW, `STORE`/`ACK` com R = 3, `catalogo.txt`.
- **E2-04 (este sprint):** o sistema **mantém** as R cópias ao longo do tempo (`Reconciler`) e os dados podem ser **recuperados** a partir das réplicas: `/recuperar` (parcial) e `recuperarTudo()` (total, depois de o disco do líder se perder). Mais o manifesto cifrado e versionado, os desafios de posse, `/config r`, os extras do `/estado` e a ferramenta `ArquivoCheck`.

Todos os comandos provisórios passaram a estar implementados.

## 0. Arrancar

```powershell
copy bot.properties.example bot.properties     # token e guild.id
mvn compile exec:java                          # líder + Discord + hub em ws://0.0.0.0:8765
```

Sem Discord (mesmos métodos que o bot):

```powershell
mvn -q compile exec:java "-Dexec.mainClass=tpf.LiderConsola" "-Dtpf.dir=dados-lider"
# token | estado | registar <texto> | rajada <n> [ms] | remover <id> | recuperar <de> <ate> | config r <n> | sair
```

Réplicas: como na E2-03 (`java -cp target/classes tpf.ReplicaService <id> ws://localhost:8765 <quota> [token]`).

**Recuperação total:** apagar tudo na pasta do líder **exceto `master.key` e `replicas.txt`** e arrancar o líder normalmente. Como existe `master.key` e não existem `catalogo.txt` nem `registos.log`, o líder entra em recuperação antes de abrir o Discord/consola (ver secção 7).

**ArquivoCheck** (só lê ficheiros):

```powershell
java -cp target/classes tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [--referencia <cópiaDaPastaDoLiderAntesDaFalha>]
```

`<pastaReplica>` é a pasta `dados-<id>` (o `eventos-<id>.txt` é procurado ao lado). `falhas.txt` tem linhas `<replica>;<instante ISO-8601>`.

`pom.xml`: `maven.compiler.release` passou de 25 para **17**. O código não usa nada depois do Java 17 e assim compila com qualquer JDK ≥ 17 (incluindo o 25).

## 1. Parâmetros novos (`Wire`)

| Constante | Valor | Propriedade |
|---|---|---|
| `RECONCILIACAO_MS` | 5000 | `tpf.reconciliacao` |
| `MANIFESTO_MS` | **30000** (escolha do grupo) | `tpf.manifesto` |
| `ESPERA_MANIFESTO_MS` | 10000 | `tpf.esperaManifesto` |
| `REPARACOES_POR_RONDA` | 20 | `tpf.reparacoes` |
| `DESAFIOS_POR_CHUNK` | 8 | — |
| `DESAFIO_BYTES` | 1024 | — |

Os outros mantêm-se como na E2-03 (R = 3, W_MIN = 2, ALFA = 1, PERIODO_HB_MS = 2000, SUSPEITA_MS = 6000, MORTA_MS = 10000, ACK_TIMEOUT_MS = 4000, SELAGEM_MS = 5000, CHUNK_MAX_BYTES = 65536, PAD_BYTES = 4096, MARGEM_BYTES = 65536, porto 8765).

**Justificação de `MANIFESTO_MS` = 30 s.** O manifesto é publicado **sempre que o catálogo muda** (na ronda seguinte, ≤ 5 s) e, além disso, a cada 30 s mesmo sem mudanças. A publicação por mudança é a que garante que as réplicas têm um catálogo recente; os 30 s (6 rondas) servem só para:
(a) uma réplica nova ou que regressou receber o manifesto sem esperar por uma alteração;
(b) limitar o custo: cada publicação cifra o catálogo e envia-o a todas as réplicas vivas (com 10 chunks, ~1,2 KB × N réplicas). Um valor de 5 s (uma por ronda) multiplicava este tráfego por 6 sem ganho, porque o catálogo não mudou. Um valor muito maior (minutos) deixava uma réplica acabada de chegar sem manifesto durante muito tempo.
Medido: no ensaio 11(a) a réplica A tinha o manifesto v1 quando falhou; o líder publicou v2 logo a seguir à reparação (mudança de catálogo), e é essa versão que a recuperação total escolhe.

## 2. Mensagens novas

Todas são texto, campos separados por `;`, bytes em Base64, com `encode()`/`decode(String)` em `Wire` (records `Fetch`, `Data`, `Delete`, `Manifesto`, `PedidoManifesto`, `PedidoInventario`, `Inventario`, `PedidoPosse`, `Posse`).

| Mensagem | Sentido / tópico |
|---|---|
| `FETCH;<pedido>;<chunkId>` | líder → `tpf-r-<id>` |
| `DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | réplica → `tpf-lider` |
| `DELETE;<chunkId>` | líder → `tpf-r-<id>` |
| `MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>` | líder → `tpf-r-<id>` · réplica → `tpf-lider` (resposta) |
| `MANIFESTO?;<pedido>` | líder → `tpf-ctl` |
| `INVENTARIO?;<pedido>` | líder → `tpf-r-<id>` ou `tpf-ctl` |
| `INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...` | réplica → `tpf-lider` (`n` é verificado no `decode`) |
| `POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>` | líder → `tpf-r-<id>` |
| `POSSE;<replica>;<pedido>;<sha256(nonce ‖ bytes)>` | réplica → `tpf-lider` |
| `HB;<id>;<usados>;<quota>;<versaoManifesto>` | réplica → `tpf-lider` (5.º campo novo; o líder aceita 4 ou 5) |

- `<pedido>`: gerado pelo líder (`Pedidos.abrir()`, `p<prefixo>-<n>`). As respostas são entregues a uma fila por pedido; uma resposta a um pedido já fechado (atrasada) é descartada.
- `<replica>` tem de ser igual ao id **autenticado** da ligação (como o ACK na E2-03). Se não for: evento `REJEITADO` e a mensagem é ignorada (`Lider.mensagemDeReplica`).
- O `INVENTARIO` espontâneo, enviado depois de cada ligação autenticada, usa o pedido `0`.

## 3. Ficheiros

**Líder** (além dos da E2-03):

```
desafios.txt       chunkId;inicio;comprimento;nonceB64;esperadoHex     (um desafio por linha; os usados saem)
manifesto.versao   a última versão publicada (inteiro)                 (escrita atómica)
```

**Réplica:** `dados-<id>/manifesto.bin` — a mensagem `MANIFESTO;...` completa, como veio do líder (escrita atómica, temporário + `ATOMIC_MOVE`), só se a versão for superior à guardada.

**Formato do manifesto (decisão do grupo).** Texto em claro antes de cifrar:

```
TPF-MANIFESTO;<versao>
TPF-CATALOGO;<R>
<linha do catalogo.txt>
<linha do catalogo.txt>
...
```

As linhas são as do `catalogo.txt` (`chunkId;lsnDe;lsnAte;tamanho;replicas;estado`). É cifrado com `ChunkCrypto.seal` (mesmo HKDF, AES-256-GCM e aad dos chunks; salt e nonce novos) e o seu `chunkId` é o SHA-256 do texto cifrado. A **versão vai também lá dentro**, autenticada pela tag GCM: ao abrir, o líder confirma que a versão interna é a do campo `<versao>`. Assim uma réplica não consegue reetiquetar um manifesto antigo como v99 (teste `manifestoAutenticaETemAVersaoLaDentro`). `R` também vai no manifesto, para a recuperação total retomar o R que estava em uso (`/config r`).

**Eventos novos** em `eventos-lider.txt` (campos separados por `;`): `SUBREPLICADO`, `REPARACAO;<chunkId>;<origem>;<destino>` (`origem` = `selados` ou a réplica do FETCH), `EXCESSO`, `REMOVIDO;<chunkId>;<replica>;<motivo>` (`excesso`, `posse` ou `desconhecido`), `POSSE_OK`, `POSSE_FALHOU`, `POSSE_SEM_RESPOSTA`, `MANIFESTO;<versao>`, `REGRESSO`, `INVENTARIO`, `INTEGRIDADE;<chunkId>;<replica>`, `RECUPERACAO`, `MANIFESTO-RECEBIDO`, `MANIFESTO-ESCOLHIDO`, `RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>`, `CONFIG`, `REJEITADO`, `FALHA`.

## 4. Classes

| Classe | | Papel |
|---|---|---|
| `Reconciler` | nova | `ronda()` a cada `RECONCILIACAO_MS` na thread "reconciliador": `repararSubreplicados`, `removerExcesso`, `desafiarPosse`, `publicarManifesto`. Também `onInventario`, `onPosse`, `abrirManifesto` |
| `Recovery` | nova | `recuperar(lsnDe, lsnAte)`, `pedirChunk`, `obterBytes` (FETCH para a reparação), `recuperarTudo` |
| `Desafios` | nova | `desafios.txt`: `gerar` na selagem, `usarUm`, `resposta` |
| `Pedidos` | nova | correlação pedido → resposta (fila por pedido) |
| `Falhas` | nova | as falhas injetadas 1, 2, 4, 5 e 6 (`-Dtpf.falha.*`) |
| `ArquivoCheck` | nova | ferramenta de análise (6 secções) |
| `Wire` | alterada | constantes e mensagens novas |
| `Catalog` | alterada | R mutável, contador de alterações, `adicionarReplica`, `removerReplica`, `chunksEntre`, `copiasNaoMortas`, `paraManifesto`, `deManifesto`, `substituir` |
| `Replicador` | alterada | `reparar` (uma ronda, sem destinos SUSPEITA), `emCurso`, R lido do catálogo, terminação contada só em cópias não MORTA |
| `ReplicaRegistry`, `HeartbeatMonitor` | alteradas | `descontar`; média do atraso dos HB (para ordenar as réplicas no FETCH) |
| `ChunkCrypto`, `Eventos`, `EntradaCatalogo` | alteradas | ganchos das falhas 2 e 6; `registarCampos`; `semReplica` |
| `Lider`, `LeaderBot`, `LiderConsola` | alteradas | arranque com recuperação, encaminhamento das mensagens novas, `/recuperar`, `/config r`, `/estado` |

## 5. O reconciliador

`ronda()` faz, por esta ordem (a primeira ronda só corre `MORTA_MS` depois do arranque, para o líder já ter recebido os HB; antes disso todas as cópias contariam como perdidas):

1. **`repararSubreplicados`** — para cada chunk, conta as cópias em réplicas **não MORTA** (VIVA e SUSPEITA) com `Catalog.copiasNaoMortas`. Menos de R → `SUBREPLICADO` (só quando o número muda, para não encher o log) e fila de prioridade com menos cópias primeiro (empate: LSN mais baixo). No máximo `REPARACOES_POR_RONDA`. Para cada um: bytes de `selados/`; se lá não estiverem, `FETCH` a uma réplica viva e **verificação do SHA-256 antes de reenviar**; depois `Replicador.reparar` escolhe com `reserveAndChoose` (exclui quem já tem o chunk) e envia `STORE`. O ACK segue o caminho da E2-03 e acrescenta a réplica ao catálogo. Evento `REPARACAO`.
2. **`removerExcesso`** — mais de R → `EXCESSO`; ordena as cópias por espaço livre (menos livre primeiro) e envia `DELETE` até ficarem R. Evento `REMOVIDO;...;excesso`.
3. **`desafiarPosse`** — um `POSSE?` por ronda, a uma réplica VIVA e ligada escolhida ao acaso e a um chunk dela que ainda tenha desafios por usar. Resposta errada → `POSSE_FALHOU`, a cópia sai do catálogo e recebe `DELETE`; a reparação acontece na ronda seguinte.
4. **`publicarManifesto`** — se o catálogo mudou desde a última publicação, ou passaram `MANIFESTO_MS`: serializa, cifra, incrementa e persiste a versão, envia a todas as réplicas não MORTA. Evento `MANIFESTO;<versao>`.

**`onInventario(replica, chunkIds)`** (em cada `INVENTARIO`): acrescenta as cópias de chunks conhecidos que o catálogo ainda não tinha; envia `DELETE` dos chunks que o catálogo não conhece (`REMOVIDO;...;desconhecido`); regista `REGRESSO` se a réplica estava MORTA.

**Desafios de posse.** Na selagem (`Lider.aoSelar`, antes do `STORE`) o líder ainda tem os bytes e pré-calcula 8 desafios por chunk: intervalo aleatório de 1024 bytes, nonce de 16 bytes, `esperado = SHA-256(nonce ‖ bytes)`. Ficam em `desafios.txt`; cada um é usado uma vez e apagado.

## 6. Recuperação parcial (`/recuperar <de> <ate>`)

`Recovery.recuperar`: `catalog.chunksEntre(de, ate)` → para cada chunk `pedirChunk`: réplicas não MORTA que o têm, ordenadas pela média do atraso dos HB (desempate pelo id); `FETCH` à primeira e espera `DATA` até `ACK_TIMEOUT_MS`; **(1) SHA-256(dados) = chunkId antes de decifrar**, **(2)** `ChunkCrypto.open` (versão da chave, aad, tag GCM). Falha em (1) ou (2) → `INTEGRIDADE;<chunkId>;<replica>` e passa à seguinte; sem resposta → passa à seguinte sem `INTEGRIDADE`. Depois `Chunk.desserializar`, filtro pelo intervalo, ordenação por LSN. Sem nenhuma cópia válida → `ERRO` e os LSN em falta vão na resposta. **Não lê `selados/` nem `registos.log`** (o teste `recuperarDevolveOIntervaloContornandoCopiasCorrompidas` apaga os `.bin` de `selados/` antes de recuperar).

No Discord: `deferReply()` (pode demorar mais de 3 s) e a resposta sai na thread "rajada": até ~1800 caracteres no texto, acima disso em anexo `recuperados-<de>-<ate>.txt`. Indica as réplicas usadas e as falhas de integridade.

## 7. Recuperação total (`recuperarTudo`)

No arranque, se existe `master.key` e não existem `catalogo.txt` nem `registos.log`:

1. aceita as ligações das réplicas de `replicas.txt` (espera por todas até `ESPERA_MANIFESTO_MS`);
2. publica `MANIFESTO?` em `tpf-ctl` e recolhe durante `ESPERA_MANIFESTO_MS`. O pedido é repetido a cada 2 s, para apanhar réplicas que ainda estão a religar (backoff);
3. abre cada manifesto: hash, depois `ChunkCrypto.open`, depois versão interna = versão do campo. **Aceita a versão mais alta que autentica**; as antigas, adulteradas e forjadas ficam em `MANIFESTO-RECEBIDO` mas são ignoradas;
4. `deManifesto` → catálogo em memória; `INVENTARIO?` em `tpf-ctl` e `aplicarInventario` a cada resposta (alterações depois dessa versão);
5. `pedirChunk` para todos os chunks do catálogo;
6. grava `selados/` (para o Arquivo não voltar a selar estes registos), `registos.log` (só a sequência contínua a partir do LSN 1), `catalogo.txt`, `desafios.txt` e `manifesto.versao` = versão recuperada (a próxima publicada é maior: senão as réplicas rejeitavam-na). Evento `RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>`;
7. o `Arquivo` abre normalmente e retoma no LSN seguinte.

Os registos do chunk aberto, ou selados e ainda sem DURAVEL, perdem-se. É a **janela de durabilidade**: até `SELAGEM_MS` (5 s) no chunk aberto + até `ACK_TIMEOUT_MS` (4 s) à espera dos ACK ≈ **9 s**. Medido no 11(e): 47, 48 e 49 registos perdidos em três execuções, todos do chunk aberto (≈ 4,7–4,9 s de rajada a 10 registos/s).

## 8. Comandos

| Comando | E2-04 |
|---|---|
| `/recuperar <de> <ate>` | registos do intervalo a partir das réplicas; anexo se forem muitos; réplicas usadas, falhas de integridade, LSN em falta |
| `/config r <n>` | `admin-arquivo`; 1 ≤ n ≤ 16. Altera R em execução; o reconciliador repara ou remove até convergir |
| `/estado` | + versão do manifesto (e a de cada réplica, do HB), chunks com < R, = R e > R cópias (não MORTA), reparações em curso, desafios por usar |

## 9. Concorrência

Quatro fontes de concorrência sobre o catálogo e o registo de réplicas: o **reconciliador** (thread "reconciliador"), o processamento de **ACK/INVENTARIO/POSSE/DATA** (threads do WebSocket), a **selagem** (JDA, "rajada", "selagem") e a **recuperação** (`/recuperar` na thread "rajada"; a total corre no arranque, antes do Discord).

| Estrutura partilhada | Quem mexe | Sincronização |
|---|---|---|
| `Catalog` (entradas, R, contador de alterações) | Replicador, Reconciler, Recovery, `/estado`, `/config r` | métodos `synchronized`; entradas imutáveis (`EntradaCatalogo` é um record): quem lê recebe uma cópia da lista |
| `ReplicaRegistry` (estado, quota, usados, reservados) | HB (WebSocket), "heartbeat", Replicador, Reconciler, Recovery | métodos `synchronized`; `reserveAndChoose` escolhe e reserva numa só secção |
| `Replicador.emCurso` | selagem, ACK (WebSocket), timeouts ("replicacao"), **Reconciler** | métodos `synchronized` no Replicador |
| `Reconciler.possePendente` | reconciliador (envia), WebSocket (`onPosse`), timeout | `ConcurrentHashMap`; `remove` atómico: a resposta e o timeout não podem os dois tratar o mesmo pedido |
| `Reconciler.subreplicadoAnunciado`, versão do manifesto | só a thread "reconciliador" (o `publicarManifesto` é `synchronized`) | confinamento a uma thread; `versaoManifesto` é `volatile` para o `/estado` |
| `Desafios` | selagem (`gerar`), reconciliador (`usarUm`), `/estado` | métodos `synchronized`; não chama ninguém |
| `Pedidos` | quem espera (reconciliador, "rajada", arranque) e WebSocket (entrega) | `ConcurrentHashMap` de `LinkedBlockingQueue`; quem espera não segura nenhum lock |
| `manifestoPorReplica` | WebSocket (HB), `/estado` | `ConcurrentHashMap` |

**Como se evita que o reconciliador leia o catálogo a meio da atualização de um ACK.** A decisão de reparar não é feita com uma contagem lida "de fora". `Replicador.reparar` é `synchronized` no Replicador, o **mesmo monitor do `onAck`**: dentro dele volta a contar as cópias (`copiasNaoMortas`), escolhe, reserva e regista a escrita em `emCurso`. Um ACK que esteja a ser processado termina antes (ou começa depois) e nunca se intercala. Além disso, o reconciliador salta os chunks com uma escrita em curso (`emCurso(chunkId)`): o chunk acabado de selar com o STORE à espera de ACK não é dado como subreplicado nem como "em falta na réplica" no `INVENTARIO`. Sem isto, a inconsistência seria: o reconciliador lê 2 cópias, o ACK da 3.ª chega, e o reconciliador envia um STORE desnecessário (4.ª cópia, removida depois como excesso) ou reserva espaço a mais.

**Ordem dos locks:** `Arquivo → Replicador → {Catalog, ReplicaRegistry} → Eventos`. `Catalog.copiasNaoMortas` não segura o lock do catálogo enquanto consulta o registo (lê as cópias, larga, consulta). `Desafios`, `Pedidos` e `Eventos` não chamam ninguém. Sem ciclos não há deadlocks.

## 10. Decisões em pontos que a ficha deixa em aberto

- **Recuperação total só sem `registos.log`.** A ficha diz "master.key existe e catalogo.txt não". Exigimos também que `registos.log` não exista, para nunca reescrever um log que ainda está no disco (por exemplo, uma pasta do E2-02 sem catálogo).
- **Uma SUSPEITA conta como cópia mas não é destino** de reparação (`Replicador.reparar` exclui as não VIVA): não faz sentido enviar um STORE a quem não está a responder.
- **POSSE sem resposta.** A ficha diz que sem resposta em `ACK_TIMEOUT_MS` é `POSSE_FALHOU`. Só o fazemos se a réplica mandou um HB **depois** do desafio (está a funcionar e não respondeu). Se não mandou HB, se se desligou ou se já não está VIVA, regista `POSSE_SEM_RESPOSTA` e deixa a decisão ao heartbeat. Motivo, visto nos ensaios: no 11(a) a réplica acabada de matar ainda estava VIVA quando o desafio expirou e perdeu a cópia por "posse"; na Falha 4 uma réplica parada com `kill -STOP` perdia uma cópia sem chegar a SUSPEITA. Isso contrariava "uma SUSPEITA não provoca reparações".
- **`POSSE_FALHOU` também envia `DELETE`** a essa réplica: senão o `STORE` de reparação podia acabar na mesma réplica, que responderia "já existe" com a cópia estragada, e o próximo `INVENTARIO` voltava a pô-la no catálogo.
- **`onInventario` também retira do catálogo** as cópias que a réplica diz já não ter (ficha 11(f): "apagar três em D", detetado por INVENTARIO). Na ronda seguinte são reparadas. Os INVENTARIO recebidos antes da 1.ª ronda são ignorados (o reconciliador pede um `INVENTARIO?` a todas nessa altura).
- **Reparação com uma só ronda.** Se o destino não responder, a ronda seguinte do reconciliador volta a tentar com outro (a fila é recalculada a cada ronda).
- **Ordem das réplicas no FETCH:** média exponencial (peso 0,3) do desvio entre o intervalo dos HB e `PERIODO_HB_MS`, medida no `HeartbeatMonitor`. Empate: id.
- **Manifesto com a versão dentro** (ver 3) e com R.
- A réplica responde ao `MANIFESTO?` lendo `manifesto.bin` do disco (é isto que permite o ensaio "trocar o manifesto.bin por uma cópia antiga").

## 11. Testes

```powershell
mvn test
```

91 testes no líder (os 81 da E2-03 + 10 novos em `ReconciliacaoTest`) e 9 na réplica (+1: `lerApagarELerIntervaloE204`). `ReconciliacaoTest` usa um hub falso que faz de réplicas (responde a FETCH e POSSE? com o "disco" de cada uma):

| Teste | O que mostra |
|---|---|
| `mensagensNovasFazemIdaEVolta` | `encode`/`decode` de todas as mensagens; `n` do INVENTARIO verificado |
| `manifestoAutenticaETemAVersaoLaDentro` | `paraManifesto`/`deManifesto`; manifesto reetiquetado, adulterado (falha o **hash**, antes de decifrar) ou de outra master key é rejeitado |
| `desafiosSaoPreCalculadosEUsadosUmaVez` | 8 por chunk em `desafios.txt`, 5 campos, nunca reutilizados |
| `suspeitaNaoReparaMortaRepara` | SUSPEITA: nada. MORTA: `SUBREPLICADO 2/3`, `REPARACAO;...;selados;D`, ACK acrescenta D |
| `semSeladosUsaFetchComOHashVerificado` | sem `selados/`: FETCH a B (adulterada) → `INTEGRIDADE`, depois C → `REPARACAO;...;C;D` |
| `excessoApagaNaQueTemMenosEspacoLivre` | 4/3 → DELETE à mais cheia |
| `configRConvergeNasRondas` | R 3 → 2 remove uma; 2 → 4 envia dois STORE |
| `inventarioAcrescentaCopiasERemoveDesconhecidos` | cópia nova entra; desconhecido → DELETE; cópia em falta sai |
| `posseErradaRetiraACopia` | `POSSE_FALHOU`, cópia fora do catálogo |
| `recuperarDevolveOIntervaloContornandoCopiasCorrompidas` | LSN 8–13 exatos e ordenados sem `selados/`; GCM errado em A → `INTEGRIDADE` → B; sem cópias → LSN em falta |

## 12. Experiências

4 réplicas (A, B, C, D), R = 3, α = 1, salvo indicação em contrário. Líder `LiderConsola` e réplicas `ReplicaService` como **processos reais** (Linux, um só computador), falhas com `kill -9`, `kill -STOP` e `kill -CONT`. O harness em Python (`teste/`) guarda as pastas, o `falhas.txt` e o relatório do `ArquivoCheck` de cada ensaio.

**11(a) Figura 4.** 90 registos → 1 chunk (LSN 1–90) em A, B, C. A morta (`kill -9`): `MORTA` a +9,2 s, `REPARACAO;…;selados;D` a +10,9 s, ACK de D 23 ms depois. Mais 5 registos (91–95) e o líder é morto antes de selar. Pasta do líder apagada exceto `master.key` e `replicas.txt`; A regressa com o manifesto **v1**. Recuperação total em 15,8 s: `MANIFESTO-RECEBIDO` A v1, B/C/D v2, todos autenticam; **escolhido v2**; `RECUPERADO;1;90;90`; o INVENTARIO de A acrescenta a 4.ª cópia → `EXCESSO 4/3` → `REMOVIDO;…;A;excesso`. LSN 91–95 perdidos (nunca selados). O registo seguinte recebe o LSN 91. ArquivoCheck: 0 duráveis perdidos, 0 texto em claro.

**11(b) Colocação** (quotas 200/300/400/500 KB, `rajada 400 50` repetida até `SUBREPLICADO`; ocupação no instante do 1.º SUBREPLICADO, reconstruída dos `usados=` dos eventos das réplicas):

| α | A | B | C | D | desvio-padrão | chunks DURAVEL antes |
|---|---|---|---|---|---|---|
| 0 | 61,5 % | 76,5 % | 59,4 % | 59,0 % | 7,2 | 6 |
| 1 | 61,5 % | 76,5 % | 45,1 % | 36,1 % | 15,5 | 5 |
| 2 | 57,4 % | 60,1 % | 59,4 % | 36,1 % | 10,0 | 5 |

Com R = 3 em 4 réplicas cada chunk vai para 3 das 4, por isso α só decide qual fica de fora, e com 5–6 chunks a amostra é pequena: estes números não mostram uma tendência clara. A distribuição de α com muitos chunks foi medida na E2-03 (`ExperienciaColocacao`, 10 000 chunkId). O que este ensaio mostra é que o 1.º `SUBREPLICADO` aparece quando a réplica mais pequena deixa de ter espaço, sem nenhuma rejeição `QUOTA`.

**11(c) Falha de réplica** durante `rajada 300 100`; vítima = a réplica com mais chunks aos 17 s; três execuções com vítimas diferentes:

| Vítima | chunks perdidos | MORTA | 1.ª REPARACAO | último ACK | reparados | excesso removido no regresso |
|---|---|---|---|---|---|---|
| C | 3 | +8,6 s | +11,2 s | +11,2 s | 3 | 3, 4,9 s depois de voltar |
| A | 3 | +8,4 s | +11,0 s | +11,0 s | 3 | 3, 4,7 s depois |
| B | 2 | +8,8 s | +11,4 s | +11,4 s | 2 | 2, 5,1 s depois |

O início da reparação = MORTA (≤ 10 s depois do último HB) + até uma ronda (5 s). A reparação em si demora ~30 ms (a partir de `selados/`). No fim, ArquivoCheck: 6/6 chunks com exatamente 3 cópias, catálogo = réplicas.

**11(d) Alteração de R** (5 chunks): `config r 2` convergiu em 3,5 s, `config r 4` em 5,0 s, `config r 3` em 5,0 s (≤ 1 ronda). Réplica E (10 MB, as outras 8 MB) + 200 registos: os **2/2** chunks novos foram para E (a réplica com mais espaço livre); nenhum chunk antigo foi movido para E (o sistema não rebalanceia).

**11(e) Falha do líder** durante `rajada 300 100`, `kill -9` aos 15 s, apagamento, recuperação total:

| Execução | aceites | recuperados | perdidos | chunk aberto no `kill` | selados sem DURAVEL | duráveis perdidos |
|---|---|---|---|---|---|---|
| 11(e) | 147 | 1–100 | 47 | 101–147 | 0 | 0 |
| 11(e) variante (B com manifesto v1) | 168 | 1–119 | 49 | 120–168 | 0 | 0 |

Os perdidos coincidem exatamente com o chunk aberto. Na variante, A, C e D foram suspensas (`kill -STOP`) nos primeiros 11 s da recuperação para que a resposta de B (v1) chegasse **primeiro**: `MANIFESTO-RECEBIDO` B v1, A/C/D v3 → **escolhido v3**.

**11(f) Adulteração** (10 chunks; depois recuperação total; 150 s de observação):

| Alteração | Detetada por | Quando | Reposta | Perda |
|---|---|---|---|---|
| D: 3 `.bin` apagados | `INVENTARIO` na recuperação (`em falta na réplica=3`) | +~20 s | sim, `REPARACAO …;selados;D` a +25,9 s | não |
| C: dois `.bin` trocados (21e2…, 1519…) | `POSSE_FALHOU` (21e2…) | +56 s | sim, a +61 s | não |
| C: o outro `.bin` trocado (1519…) | não detetado em 150 s | — | não | não (A tem uma cópia válida) |
| B: 1 byte alterado (1519…) | não detetado em 150 s | — | não | não |

Nenhum `INTEGRIDADE`: a recuperação foi buscar cada chunk à réplica com menos atraso de HB, que tinha sempre uma cópia boa. O chunk 1519… acabou com **uma só cópia válida** (A) com o catálogo a dizer 3 — o `ArquivoCheck` mostra-o (`hash errado em [B, C]`). Limitação real: um desafio por ronda, sobre 1024 bytes de ~69 KB (1,5 % do chunk). Um byte alterado só é apanhado se cair no intervalo desafiado ou se essa cópia for usada num FETCH.

**Falhas injetadas:**

| # | Propriedade | Ensaio | Resultado |
|---|---|---|---|
| 1 | `-Dtpf.falha.semReserva=true` | `rajada 200 10`, quotas 50 000 B, `chunkMaxBytes=16384`, `margemBytes=0`, as 4 réplicas paradas 3 s (`kill -STOP`, menos do que SUSPEITA) | com reserva: 8 STORE, 0 `QUOTA`. Sem reserva: **18 STORE, 10 rejeições `QUOTA`** (A 3, B 3, C 1, D 3), vistas pelo ArquivoCheck. Com as réplicas rápidas (ACK em ~20 ms) e a margem de 64 KB, a diferença não aparece: a reserva só importa na janela escolha→ACK |
| 2 | `-Dtpf.falha.idEmClaro=true` | 20 registos | todas as réplicas recusam o STORE (`SHA-256 do .bin diferente do chunkId`): 0 ACK, 0 DURAVEL, `SUBREPLICADO 0/3`, 6 reparações falhadas. Os dados só existem no líder |
| 3 | réplica D com `-Dtpf.falha=ack-antes` | 30 registos | D envia ACK sem gravar e termina. `DURAVEL copias=2/3` com os ACK de **D e A**: durante 5 ms houve um chunk "durável" com **1 cópia real**. D MORTA a +13,6 s, `REPARACAO …;selados;B` a +18,2 s |
| 4 | `-Dtpf.falha.soVivas=true` | B parada com `kill -STOP` 10 s (e 8 s) | controlo: **0 reparações** (10 s e 8 s). Com a falha: **2 reparações** aos +5,6 s (10 s) e 1 aos +5,9 s (8 s), mal B ficou SUSPEITA, e depois do `kill -CONT` as cópias a mais são removidas como `excesso`. Com 10 s, B chega a MORTA ~1 s antes do CONT (o último HB foi até 2 s antes do STOP) |
| 5 | `-Dtpf.falha.primeiroManifesto=true` | ensaio 11(e) variante | B (v1) responde primeiro e é **aceite**: `RECUPERADO;1;20;20`. O INVENTARIO das outras traz chunks que o v1 não conhece → `DELETE` (`desconhecido`) em A, B, C e D: **100 registos duráveis perdidos** (LSN 21–120), além dos 48 do chunk aberto |
| 6 | `-Dtpf.falha.nonceZero=true` | `rajada 300 0` | todos os `.hdr` com nonce `AAAA…` (zero). Mesmo assim os salts são diferentes (3 chunks, 3 salts), logo as chaves HKDF também, e o XOR de dois textos cifrados tem 36,9 % de bytes imprimíveis (aleatório: 37,1 %). `/recuperar 1 300` devolve os 300. O salt aleatório por chunk salvou a confidencialidade; o perigo voltaria se o salt também se repetisse (mesma chave + mesmo nonce em GCM) |

## 13. Tabelas da secção 13

**Métricas de desempenho**

| Métrica | Valor medido | Ensaio |
|---|---|---|
| Deteção de uma réplica morta (falha → MORTA) | 8,4–9,2 s | 11(a), 11(c) |
| Falha → 1.ª reparação | 10,9–11,4 s | 11(a), 11(c) |
| Duração da reparação (1.º REPARACAO → último ACK) | 23–34 ms (2–3 chunks de ~29 KB, de `selados/`) | 11(c) |
| Regresso → excesso removido | 4,7–5,1 s | 11(c) |
| Convergência de `/config r` | 3,5–5,0 s | 11(d) |
| Recuperação total (arranque → `Líder pronto`) | 15,6–15,8 s (24,4 s com 3 réplicas atrasadas 11 s) | 11(a), 11(e) |
| Registos perdidos numa falha do líder | 47–49 (= chunk aberto) | 11(e) |
| Desvio-padrão da ocupação (α = 0 / 1 / 2) | 7,2 / 15,5 / 10,0 pontos | 11(b) |
| Ocorrências de texto em claro nas réplicas | 0 em todos os ensaios | ArquivoCheck |

**Cenários de falha**

| Cenário | Escritas aceites durante a falha | Menor n.º de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição automática |
|---|---|---|---|---|---|
| Réplica morta (11a, 11c) | sim, todas (300/300 no 11c) | 2 | 0 | heartbeat: MORTA a +8,4–9,2 s; `SUBREPLICADO` na ronda seguinte | sim, a +11 s |
| Réplica regressa (11c) | sim | — (4 cópias, excesso) | 0 | `INVENTARIO` + `REGRESSO` ao religar | sim, `DELETE` em ~5 s |
| Réplica parada 10 s, `kill -STOP` (Falha 4, controlo) | sim | 2 (SUSPEITA conta) | 0 | heartbeat: SUSPEITA a +5 s | não é preciso (0 reparações) |
| Líder morto e disco apagado (11e) | não (o líder está em baixo); depois retoma | 3 | 47–49, só do chunk aberto | `recuperarTudo` no arranque | sim, 15,6 s |
| Manifesto antigo numa réplica (11e var.) | — | 3 | 49 (chunk aberto) | `MANIFESTO-RECEBIDO … v1`, ignorado | sim |
| `.bin` apagados em D (11f) | — | 2 | 0 | `INVENTARIO`, +~20 s | sim, +25,9 s |
| `.bin` trocados em C (11f) | — | 1 válida (1519…) | 0 | `POSSE_FALHOU` a +56 s (só um dos dois) | sim para o detetado; o outro não em 150 s |
| Byte alterado em B (11f) | — | 1 válida (1519…) | 0 | não detetado em 150 s | não |
| Falha 1 (sem reserva) | sim | 0 (4 chunks sem cópia) | 0 no líder | réplicas: 10 `QUOTA`; ArquivoCheck | não |
| Falha 2 (id em claro) | sim, mas nenhuma DURAVEL | 0 | todos, se o líder se perder | réplicas (`SHA-256 … diferente`) | não (a reparação falha sempre) |
| Falha 3 (ACK antes de gravar) | sim | **1 real** com DURAVEL anunciado | 0 | heartbeat: MORTA a +13,6 s | sim, +18,2 s |
| Falha 4 (só VIVA contam) | sim | 2 | 0 | — | reparações desnecessárias a +5,6 s e DELETE no regresso |
| Falha 5 (1.º manifesto) | — | — | **100 duráveis** + 48 | ninguém: o líder aceita v1 | não; apaga os chunks "desconhecidos" |
| Falha 6 (nonce zero) | sim | 3 | 0 | ninguém (o salt por chunk evita o dano) | — |

## 14. Questões de reflexão

**1. Porque é que é o catálogo, e não as réplicas, que torna os dados recuperáveis? O que se perderia se só existissem os chunks?**
As réplicas guardam blobs cifrados com o nome do seu hash; não sabem o que contêm. O catálogo é o mapa: que chunks existem, que LSN tem cada um, onde estão as cópias, que R se usa e qual o estado (SELADO ou DURAVEL). Só com os chunks, um líder novo teria de perguntar a todas as réplicas por tudo o que têm, decifrar tudo e ordenar pelo LSN lá dentro. Não saberia se falta algum chunk (um buraco nos LSN pode ser perda ou só uma réplica desligada), não saberia distinguir um chunk legítimo de lixo que alguém pôs lá (só a GCM o diria, chunk a chunk), não saberia quantas cópias cada um devia ter, e apagaria ou manteria o excesso às cegas. Por isso o catálogo também é replicado: cifrado, como manifesto.

**2. Na Figura 4, o que acontece a c1 quando A regressa em t = 62 s com o manifesto v1? Porque é que v1 é ignorado, e o que garante que uma réplica não consegue fazer passar um manifesto falso?**
No nosso 11(a): o líder novo recebe v1 de A e v2 de B, C, D; todos autenticam e escolhe o de versão mais alta (`Recovery.recuperarTudo`, `m.versao() > versaoEscolhida`). O catálogo v2 diz que c1 está em B, C, D. O INVENTARIO de A mostra que A também tem c1, por isso `aplicarInventario` acrescenta-o (4 cópias), a ronda seguinte regista `EXCESSO 4/3` e apaga a cópia da réplica com menos espaço livre (aqui A). v1 é ignorado porque é mais antigo: descreve c1 em A, B, C, antes da reparação. Uma réplica não consegue forjar um manifesto: não tem a master key, e o líder verifica o SHA-256 (= chunkId), depois a tag GCM com a chave derivada (HKDF) e o aad. Qualquer alteração falha. Também não consegue reetiquetar um manifesto antigo como novo: a versão está dentro do texto cifrado e é comparada com o campo. O que pode fazer é devolver um antigo, autêntico, e é por isso que se escolhe o mais alto entre **todas** as réplicas (a Falha 5 mostra o custo de não o fazer: 100 registos duráveis apagados).

**3. Que informação dá o manifesto v3 a uma réplica que o guarda? Justificar com o modelo zero-knowledge.**
Praticamente nenhuma: é texto cifrado com AES-256-GCM e uma chave que só o líder consegue derivar. A réplica vê só metadados: a versão (quantas vezes o catálogo mudou), o tamanho (que cresce com o número de chunks) e quando chega. Não vê que chunks existem, onde estão as cópias nem os LSN. Os dados continuam a ser só bytes cifrados para ela, tal como os chunks; o ArquivoCheck confirma 0 textos em claro em todas as pastas das réplicas, incluindo o `manifesto.bin`.

**4. Porque é que o chunkId é calculado sobre o texto cifrado e não sobre o texto em claro? Relacionar com a Falha 2.**
Porque quem verifica o hash são as réplicas e o líder antes de decifrar, e as réplicas só têm o texto cifrado. Com o id sobre o cifrado, qualquer um verifica a integridade sem a chave (`Armazem.guardar` recusa um `.bin` cujo hash não é o nome). Com o id sobre o claro (Falha 2), as réplicas recusam todos os STORE (0 ACK, 0 DURAVEL) e o líder também não podia verificar uma cópia antes de a decifrar. Além disso, o id sobre o claro fugiria informação: dois registos iguais dariam o mesmo id, e quem adivinhasse um texto podia confirmar o palpite calculando o hash.

**5. Mostrar no código onde se constrói o aad, onde se verifica o hash antes de decifrar e como recuperarTudo escolhe a versão mais alta.**
- aad: `ChunkCrypto.aad` (linha 139): `"tpf-v1" ‖ keyVersion ‖ salt ‖ nonce`, usado em `seal` (l. 72) e em `open` (l. 104).
- hash antes de decifrar: `Recovery.pedirChunk` (l. 102, `// (1) hash ANTES de decifrar`); `Reconciler.abrirManifesto` (l. 364–367) para os manifestos; e `ChunkCrypto.open` volta a confirmá-lo (l. 85) antes da GCM.
- versão mais alta: `Recovery.recuperarTudo` (l. 222): `boolean melhor = Falhas.PRIMEIRO_MANIFESTO ? escolhido == null : m.versao() > versaoEscolhida`, só para manifestos que passaram em `abrirManifesto` (hash, GCM e versão interna, l. 374).

**6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante o processamento de um ACK? Como foi evitada?**
O reconciliador conta 2 cópias, entretanto chega o ACK da 3.ª e o reconciliador, com a contagem velha, envia mais um STORE: fica com 4 cópias (removidas depois como excesso) ou reserva espaço que não era preciso. No sentido contrário, o reconciliador podia retirar do catálogo uma cópia "em falta" que acabou de ser confirmada. Evitado assim: a decisão é tomada dentro de `Replicador.reparar`, que é `synchronized` no mesmo monitor do `onAck` e volta a contar lá dentro; os chunks com escrita em curso são saltados (`emCurso`) na reparação, no excesso e no INVENTARIO; e o catálogo devolve cópias imutáveis das entradas.

**7. Porque é que as cópias de réplicas SUSPEITA continuam a contar? Comparar com os resultados da Falha 4.**
Porque SUSPEITA quer dizer "faltaram alguns HB", e a causa mais comum é uma pausa curta (reinício, GC longa, rede). Reparar logo custa cópias e rede, e quando a réplica volta tudo isso é desfeito com DELETE. Na Falha 4 (só VIVA contam), B parada 8 s causou 1 reparação aos +5,9 s, desfeita com `REMOVIDO …;excesso` 5 s depois de voltar; com 10 s, 2 reparações e 2 DELETE. No controlo, 0 reparações nos dois casos. A segurança não piora: com R = 3 e uma SUSPEITA ainda há 2 cópias, e se ela passar a MORTA a reparação começa na ronda seguinte.

**8. No ensaio 11(e), quantos registos se perderam? Coincidem com os do chunk aberto ou à espera de ACK? Relacionar com a janela de durabilidade.**
47 (LSN 101–147) e, nas variantes, 48 e 49. Coincidem exatamente com o chunk aberto no instante do `kill -9`; não havia chunks selados à espera de ACK (os ACK chegam em ~20–70 ms). Nenhum registo durável se perdeu (ArquivoCheck). A janela é `SELAGEM_MS + ACK_TIMEOUT_MS` ≈ 9 s no pior caso; com a rajada a 10 registos/s, um chunk aberto dura até 5 s, ou seja até ~50 registos, o que bate com 47–49.

**9. Porque é que os desafios de posse são pré-calculados pelo líder e não podem ser reutilizados?**
Pré-calculados porque, depois do STORE, o líder pode já não ter os bytes (`selados/` pode perder-se, e a verificação não pode depender de ir buscar o chunk à própria réplica que está a ser verificada). Na selagem o líder tem os bytes de certeza e guarda só `SHA-256(nonce ‖ bytes)`, que é pequeno. Não podem ser reutilizados porque, depois de uma réplica ver o pedido e devolver a resposta, pode guardar esse par (intervalo, nonce) → resposta e apagar o chunk: um segundo desafio igual passaria sem ela ter os bytes. Com nonce novo e intervalo aleatório, a única forma de responder é ter os bytes. O lado fraco, medido no 11(f): 8 desafios × 1024 bytes cobrem ~12 % de um chunk de 69 KB, e um byte alterado fora desses intervalos não é apanhado.

**10. A recuperação depende de um único líder. Que problema novo surge ao substituí-lo por um conjunto de candidatos que partilhem a master key?**
Passa a ser possível haver **dois líderes ao mesmo tempo** (por exemplo, depois de uma partição de rede, cada um julga que o outro morreu). Os dois atribuem LSN, selam chunks e publicam manifestos com a mesma chave: LSN repetidos com conteúdos diferentes, catálogos divergentes, e versões de manifesto que podem colidir (v7 de um e v7 do outro, ambos autênticos). As réplicas não conseguem distinguir qual é o "certo", porque qualquer candidato com a master key produz manifestos válidos. Seria preciso eleição com quórum, um termo/época dentro do manifesto e nos LSN (para ordenar líderes) e cercar o líder antigo (fencing). Há também mais sítios onde a master key pode ser roubada. Isto está fora do âmbito do trabalho.
