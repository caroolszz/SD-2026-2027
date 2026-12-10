# Testes do E2-04 (processos reais)

- `harness.py` — arranca o líder (`tpf.LiderConsola`) e as réplicas (`tpf.ReplicaService`) como processos, cada ensaio numa pasta limpa; `kill -9`, `kill -STOP/-CONT`; corre o `ArquivoCheck`.
- `e11a.py` — ensaio 11(a) (Figura 4).
- `exps.py` — 11(b)–(f) e falhas 1–6: `python3 exps.py e11b e11c e11d e11e:11e e11e:11e-var:1:18843 e11e:11e-falha5:1:18845:1 e11f falha1 falha2 falha3 falha4:10 falha4:8 falha6`
- `runs/<ensaio>/` — `resultado.json`, `arquivocheck.txt` e `falhas.txt` de cada ensaio (as pastas completas não vão no zip).
- `resultados.json` — tudo junto.

Os caminhos das classes (`CP_LIDER`, `CP_REPLICA`) no topo do `harness.py` têm de apontar para as classes compiladas. Corrido em Linux; os tempos no teu PC serão diferentes, mas as conclusões não.
`runs/f1-rapidas-*` e `runs/f1-margem64-*` são as tentativas da Falha 1 em que a diferença não aparecia (ver README, secção 12).
