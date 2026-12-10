"""11(a) Figura 4: 90 registos, falhar A, reparação, +5 registos, apagar o líder, A regressa com o manifesto antigo."""
import json, shutil, time
from harness import *

raiz, l, reps = montar("11a", {"A": 8_000_000, "B": 8_000_000, "C": 8_000_000, "D": 8_000_000}, 18801)
res = {}
for i in range(1, 91):
    l.cmd(f"registar fig4 registo {i}", "Registado")
assert esperar(lambda: l.ev("DURAVEL"), 30)
assert esperar(lambda: len(l.ev("MANIFESTO")) >= 1, 20)
time.sleep(4)   # os ACK restantes e o manifesto com 3 cópias
cat = l.catalogo()
res["catalogo_antes"] = [(c["de"], c["ate"], c["replicas"]) for c in cat]
c1 = cat[0]["chunkId"]
vA = (reps["A"].dados / "manifesto.bin").read_text().split(";")[1]
res["manifesto_em_A_ao_falhar"] = int(vA)
t_falha = time.time()
falhas = [f"A;{agora_iso()}"]
reps["A"].matar()
assert esperar(lambda: any(r.startswith(c1) for r in l.ev("REPARACAO")), 40)
assert esperar(lambda: any(a.startswith(c1) and not a.endswith(" A") for a in l.ev("ACK")[3:]), 20)
res["reparacao"] = l.ev("REPARACAO")
res["t_reparacao_s"] = round(l.ev_t("REPARACAO")[0][0] - t_falha, 2)
time.sleep(6)   # deixa sair o manifesto com a reparação
res["manifestos_publicados"] = l.ev("MANIFESTO")
for i in range(91, 96):
    l.cmd(f"registar fig4 registo {i}", "Registado")
# falha do líder antes de selar 91-95
shutil.copytree(l.pasta, raiz / "lider-referencia")
l.matar()
apagar_disco_lider(l.pasta)
res["ficheiros_lider_apos_apagar"] = sorted(p.name for p in l.pasta.iterdir())
reps["A"] = reiniciar(reps["A"])   # regressa com o manifesto v1
time.sleep(2)
t0 = time.time()
l2 = Lider(l.pasta, 18801, espera_pronto=120)
res["recuperacao_s"] = round(time.time() - t0, 1)
res["manifestos_recebidos"] = l2.ev("MANIFESTO-RECEBIDO")
res["manifesto_escolhido"] = l2.ev("MANIFESTO-ESCOLHIDO")
res["recuperado"] = l2.ev("RECUPERADO")
res["inventario"] = l2.ev("INVENTARIO")
res["regresso"] = l2.ev("REGRESSO")
time.sleep(25)   # rondas do reconciliador: excesso
res["excesso"] = l2.ev("EXCESSO")
res["removido"] = l2.ev("REMOVIDO")
r = l2.cmd("registar depois da recuperação", "Registado")
res["proximo_lsn"] = r
res["erros"] = l2.ev("ERRO")
res["estado"] = l2.estado()
(raiz / "falhas.txt").write_text("\n".join(falhas) + "\n")
l2.matar()
for x in reps.values(): x.matar()
res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()], raiz / "falhas.txt", raiz / "lider-referencia")
json.dump(res, open(raiz / "resultado.json", "w"), indent=1, ensure_ascii=False)
print(json.dumps(res, indent=1, ensure_ascii=False))
