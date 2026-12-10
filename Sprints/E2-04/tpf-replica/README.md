# tpf-replica (Sprint E2-04)

Réplica voluntária do arquivo distribuído. Java 17+, pacote `tpf`, sem dependências além do JDK (`java.net.http.WebSocket`, Ed25519, SHA-256).

```powershell
mvn -q compile
java -cp target/classes tpf.ReplicaService <id> <url> <quotaBytes> [token]
java -cp target/classes tpf.ReplicaService r1 ws://localhost:8765 8388608 <token de /replica-token>
mvn test   # 9 testes (Armazem, ParChaves)
```

O formato das mensagens, as decisões e as questões de reflexão estão no [README do líder](../tpf-lider/README.md).

## O que faz

| Fase | Comportamento |
|---|---|
| Arranque | lê ou cria o par Ed25519 em `dados-<id>/` (`chave-privada.pk8` em PKCS#8, `chave-publica.x509` em X.509, só o dono tem acesso). `usados` = soma dos `.bin` |
| Ligação | `OLA` (com chave e token no 1.º registo) → `DESAFIO` → `PROVA` → `OK` → `SUB tpf-r-<id>`, `SUB tpf-ctl`, `INVENTARIO;<id>;0;<n>;...` (espontâneo), 1.º `HB` |
| Heartbeat | `PUB;tpf-lider;HB;<id>;<usados>;<quota>;<versaoManifesto>` a cada `PERIODO_HB_MS` (E2-04: 5.º campo, 0 = sem manifesto) |
| Religação | backoff exponencial de 1 s até 30 s, que volta a 1 s depois de um `OK` |
| `STORE` | já existe → `ACK` sem reescrever; não cabe → `QUOTA` e não responde; SHA-256 ≠ chunkId → recusa; senão grava `.hdr` e `.bin` (temporário + fsync + `ATOMIC_MOVE`), atualiza `usados` e **só depois** envia `ACK` |

| `FETCH` (E2-04) | lê `.hdr` e `.bin` e responde `DATA;<id>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>`. Se não tiver o chunk, não responde. **Não verifica nem corrige** o que devolve: quem verifica é o líder |
| `DELETE` (E2-04) | apaga `.bin` (primeiro) e `.hdr`, desconta `usados`, evento `REMOVIDO` |
| `MANIFESTO` (E2-04) | grava `manifesto.bin` (a mensagem inteira, temporário + `ATOMIC_MOVE`) **só se a versão for superior** à guardada; a versão passa a ir no HB. Nunca o decifra |
| `MANIFESTO?` (E2-04) | responde com o `manifesto.bin` lido do disco, se existir |
| `INVENTARIO?` (E2-04) | `INVENTARIO;<id>;<pedido>;<n>;<chunkId>,...` |
| `POSSE?` (E2-04) | lê `comprimento` bytes a partir de `inicio` do `.bin` e responde `POSSE;<id>;<pedido>;SHA-256(nonce ‖ bytes)`; sem o chunk não responde |

O chunkId tem de ter 64 caracteres hexadecimais, porque vira nome de ficheiro (isto impede `../`). A réplica só recebe bytes cifrados e o `.hdr` (versão da chave, salt e nonce, que não são segredos).

Eventos em `eventos-<id>.txt`: `ARRANQUE`, `LIGADO`, `DESLIGADO`, `RELIGAR <ms>`, `STORE`, `QUOTA`, `ERRO`, e na E2-04 `FETCH`, `REMOVIDO`, `MANIFESTO`, `MANIFESTO?`, `FALHA`.

**Threads:** as callbacks do WebSocket só juntam os fragmentos e passam cada mensagem completa à thread "trabalho" (única, por isso `STORE` e `usados` nunca se misturam). A thread "relogio" agenda os HB e as religações. Os envios usam um lock próprio e esperam pelo fim de cada envio, porque o WebSocket do JDK não aceita envios sobrepostos.

## Falhas para as experiências (`-Dtpf.falha=...`)

| Valor | Experiência |
|---|---|
| `prova-outra-chave` | 1: a `PROVA` é assinada com uma chave que o hub não conhece |
| `hash-errado` | 8: grava o chunk, mas o `ACK` leva um hash errado |
| `id-falso:<outroId>` | 9: o `ACK` diz ser de outra réplica |
| `ack-antes` | E2-04, Falha 3: envia o `ACK` antes de gravar e termina logo a seguir (`Runtime.halt`) |
