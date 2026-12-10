"""Experiências 11(b)–(f) e falhas 1–6 do E2-04, com processos reais."""
import json, os, re, shutil, sys, threading, time
from harness import *

MB = 1_000_000


def estado_copias(l):
    s = l.estado()
    m = re.search(r"Cópias: < R (\d+) · = R (\d+) · > R (\d+)", s)
    return tuple(map(int, m.groups())) if m else None


def guardar(raiz, res):
    json.dump(res, open(raiz / "resultado.json", "w"), indent=1, ensure_ascii=False)
    print(json.dumps({k: v for k, v in res.items() if k != "arquivocheck"}, indent=1, ensure_ascii=False))
    print(res.get("arquivocheck", ""))
    sys.stdout.flush()


def fechar(l, reps):
    try: l.matar()
    except Exception: pass
    for x in reps.values():
        try: x.matar()
        except Exception: pass


def rajada_async(l, n, ms):
    l.cmd(f"rajada {n} {ms}")


# ---------------------------------------------------------------------------
def e11b():
    out = {}
    for alfa in ("0", "1", "2"):
        raiz, l, reps = montar(f"11b-a{alfa}", {"A": 200_000, "B": 300_000, "C": 400_000, "D": 500_000}, 18811, alfa=alfa)
        n = 0
        while not l.ev("SUBREPLICADO") and n < 4:
            l.cmd("rajada 400 50", "Rajada concluída", 120)
            n += 1
            time.sleep(8)   # selagem + ACK
        res = {"rajadas": n, "subreplicado": l.ev("SUBREPLICADO")[:3], "duraveis": len(l.ev("DURAVEL")),
               "rejeicoes_quota": sum(len(r.ev("QUOTA")) for r in reps.values())}
        fechar(l, reps)
        res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()])
        oc = re.findall(r"^(\w)\s+(\d+) B /\s+(\d+) B\s+([\d.]+) %", res["arquivocheck"], re.M)
        res["ocupacao"] = {a: float(p) for a, u, q, p in oc}
        res["desvio"] = float(re.search(r"desvio-padrão das percentagens: ([\d.]+)", res["arquivocheck"]).group(1))
        guardar(raiz, res)
        out[alfa] = res
    return out


def e11c():
    out = {}
    usadas = []
    for k in range(3):
        raiz, l, reps = montar(f"11c-{k + 1}", {r: 8 * MB for r in "ABCD"}, 18824 + k)
        t = threading.Thread(target=rajada_async, args=(l, 300, 100)); t.start()
        time.sleep(17)
        # vítima: a réplica (ainda não usada) com mais chunks nesse instante — uma réplica sem chunks não testa nada
        vitima = max((r for r in "ABCD" if r not in usadas), key=lambda r: len(reps[r].bins()))
        usadas.append(vitima)
        n_vitima = len(reps[vitima].bins())
        falhas = [f"{vitima};{agora_iso()}"]
        reps[vitima].matar()
        l.esperar_linha("Rajada concluída", 120)
        time.sleep(8)
        assert esperar(lambda: (estado_copias(l) or (1,))[0] == 0, 90, 1)
        t_ok = agora_iso()
        res = {"vitima": vitima, "chunks_da_vitima": n_vitima, "chunks": len(l.catalogo()), "subreplicado": len(l.ev("SUBREPLICADO")),
               "reparacoes": len(l.ev("REPARACAO")), "convergiu_em": t_ok}
        reps[vitima] = reiniciar(reps[vitima])
        t_volta = time.time()
        esperar(lambda: any("excesso" in r for r in l.ev("REMOVIDO")), 60)
        time.sleep(12)
        res["regresso"] = l.ev("REGRESSO")
        res["excesso_removido"] = len([r for r in l.ev("REMOVIDO") if r.endswith("excesso")])
        res["desconhecidos_removidos"] = len([r for r in l.ev("REMOVIDO") if r.endswith("desconhecido")])
        ex = l.ev_t("REMOVIDO")
        res["t_ate_excesso_removido_s"] = round(max(t for t, r in ex if r.endswith("excesso")) - t_volta, 1) if ex else None
        res["copias_final"] = estado_copias(l)
        (raiz / "falhas.txt").write_text("\n".join(falhas) + "\n")
        fechar(l, reps)
        res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()], raiz / "falhas.txt")
        guardar(raiz, res)
        out[vitima] = res
    return out


def convergir(l, r, t=120):
    t0 = time.time()
    ok = esperar(lambda: (lambda c: c is not None and c[0] == 0 and c[2] == 0)(estado_copias(l)), t, 0.5)
    return round(time.time() - t0, 1) if ok else None


def e11d():
    raiz, l, reps = montar("11d", {r: 8 * MB for r in "ABCD"}, 18831)
    l.cmd("rajada 600 0", "Rajada concluída", 120)
    time.sleep(10)
    res = {"chunks": len(l.catalogo()), "inicial": estado_copias(l)}
    for r in (2, 4, 3):
        l.cmd(f"config r {r}", "R=")
        res[f"r{r}_s"] = convergir(l, r)
        res[f"r{r}_copias"] = estado_copias(l)
    tok = l.token()
    reps["E"] = Replica(l.pasta.parent / "replicas", "E", 18831, 10 * MB, tok)
    assert esperar(lambda: any(x.startswith("E NOVA -> VIVA") for x in l.ev("ESTADO")), 30)
    antes = {c["chunkId"] for c in l.catalogo()}
    time.sleep(6)
    l.cmd("rajada 200 0", "Rajada concluída", 120)
    time.sleep(12)
    novos = [c for c in l.catalogo() if c["chunkId"] not in antes]
    res["chunks_novos"] = len(novos)
    res["chunks_novos_em_E"] = sum("E" in c["replicas"] for c in novos)
    res["chunks_antigos_em_E"] = sum("E" in c["replicas"] for c in l.catalogo() if c["chunkId"] in antes)
    res["ocupacao_estado"] = l.estado()
    fechar(l, reps)
    res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()])
    guardar(raiz, res)
    return res


def e11e(nome, variante=False, porto=18841, falha5=False):
    raiz, l, reps = montar(nome, {r: 8 * MB for r in "ABCD"}, porto)
    res = {}
    if variante:
        for i in range(20): l.cmd(f"registar antes {i}", "Registado")
        assert esperar(lambda: (reps["B"].dados / "manifesto.bin").exists(), 30)
        time.sleep(1)
        shutil.copy(reps["B"].dados / "manifesto.bin", raiz / "manifesto-antigo-B.bin")
        res["manifesto_antigo_v"] = (raiz / "manifesto-antigo-B.bin").read_text().split(";")[1]
    t = threading.Thread(target=rajada_async, args=(l, 300, 100)); t.start()
    time.sleep(15)
    l.matar()
    t_kill = time.time()
    shutil.copytree(l.pasta, raiz / "lider-referencia")
    # o que estava por proteger no instante da falha
    ev = [x.split(";", 2) for x in (raiz / "lider-referencia/eventos-lider.txt").read_text().splitlines()]
    regs = [int(x.split(";")[0]) for x in (raiz / "lider-referencia/registos.log").read_text().splitlines() if x]
    res["registos_aceites"] = len(regs)
    seladas = [re.search(r"lsn=(\d+)-(\d+)", x[2]).groups() for x in ev if x[1] == "SELADO"]
    duraveis = {x[2].split()[0] for x in ev if x[1] == "DURAVEL"}
    ids = [re.search(r"chunkId=(\w+)", x[2]).group(1) for x in ev if x[1] == "SELADO"]
    ultimo_selado = max((int(b) for a, b in seladas), default=0)
    res["aberto_no_kill"] = [ultimo_selado + 1, max(regs)] if max(regs) > ultimo_selado else []
    res["selados_sem_duravel_no_kill"] = [f"{a}-{b}" for (a, b), i in zip(seladas, ids) if i not in duraveis]
    apagar_disco_lider(l.pasta)
    if variante:
        shutil.copy(raiz / "manifesto-antigo-B.bin", reps["B"].dados / "manifesto.bin")
    props = {"falha.primeiroManifesto": "true"} if falha5 else {}
    if variante:
        # Para a ordem de chegada não depender da sorte: A, C e D ficam suspensas (kill -STOP) durante os
        # primeiros 11 s. O novo líder espera ESPERA_MANIFESTO_MS por elas, publica MANIFESTO? e só B
        # (manifesto antigo) responde; A, C e D voltam e respondem aos MANIFESTO? repetidos a cada 2 s.
        for r in "ACD": sigstop(reps[r])
        def retomar():
            time.sleep(11)
            for r in "ACD": sigcont(reps[r])
        threading.Thread(target=retomar, daemon=True).start()
    t0 = time.time()
    l2 = Lider(l.pasta, porto, espera_pronto=120, **props)
    res["recuperacao_s"] = round(time.time() - t0, 1)
    res["manifestos"] = l2.ev("MANIFESTO-RECEBIDO")
    res["escolhido"] = l2.ev("MANIFESTO-ESCOLHIDO")
    res["recuperado"] = l2.ev("RECUPERADO")
    res["erros"] = l2.ev("ERRO")
    time.sleep(20)
    res["removido"] = l2.ev("REMOVIDO")
    res["copias"] = estado_copias(l2)
    r = l2.cmd("registar depois da recuperação", "Registado")
    res["proximo"] = r
    fechar(l2, reps)
    res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()], None, raiz / "lider-referencia")
    m = re.search(r"nunca selados: (\d+).*\n.*selados sem DURAVEL: (\d+).*\n.*DURÁVEIS \(não deviam existir\): (\d+)", res["arquivocheck"])
    res["perdidos"] = dict(nunca_selados=int(m.group(1)), selados_sem_duravel=int(m.group(2)), duraveis=int(m.group(3)))
    guardar(raiz, res)
    return res


def e11f():
    raiz, l, reps = montar("11f", {r: 8 * MB for r in "ABCD"}, 18851)
    l.cmd("rajada 1200 0", "Rajada concluída", 120)
    time.sleep(10)
    assert esperar(lambda: (estado_copias(l) or (1,))[0] == 0, 60, 1)
    res = {"chunks": len(l.catalogo())}
    shutil.copytree(l.pasta, raiz / "lider-referencia")
    # B: um byte alterado; C: dois .bin trocados; D: três .bin apagados
    b = reps["B"].bins()[0]; dados = bytearray(b.read_bytes()); dados[100] ^= 0xFF; b.write_bytes(bytes(dados))
    c1, c2 = reps["C"].bins()[:2]; x1, x2 = c1.read_bytes(), c2.read_bytes(); c1.write_bytes(x2); c2.write_bytes(x1)
    apagados = [p.stem for p in reps["D"].bins()[:3]]
    for p in reps["D"].bins()[:3]: p.unlink()
    res["adulterados"] = {"B": [b.stem[:12]], "C": [c1.stem[:12], c2.stem[:12]], "D": [x[:12] for x in apagados]}
    t_adult = time.time()
    l.matar()
    apagar_disco_lider(l.pasta)
    l2 = Lider(l.pasta, 18851, espera_pronto=120)
    res["recuperado"] = l2.ev("RECUPERADO")
    res["integridade"] = [(round(t - t_adult, 1), r[:12] + "…" + r[64:]) for t, r in l2.ev_t("INTEGRIDADE")]
    res["inventario"] = l2.ev("INVENTARIO")
    res["erros"] = l2.ev("ERRO")
    time.sleep(150)   # rondas: reparações e desafios de posse
    res["posse_falhou"] = [(round(t - t_adult, 1), r[:12] + "…" + r[64:]) for t, r in l2.ev_t("POSSE_FALHOU")]
    res["posse_ok"] = len(l2.ev("POSSE_OK"))
    res["reparacao"] = [(round(t - t_adult, 1), r[:12] + "…" + r[64:]) for t, r in l2.ev_t("REPARACAO")]
    res["copias"] = estado_copias(l2)
    fechar(l2, reps)
    res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()], None, raiz / "lider-referencia")
    guardar(raiz, res)
    return res


# ---------------------------------------------------------------------------
def falha1():
    out = {}
    # chunks de 16 KB: com /rajada 200 10 selam-se ~6 chunks em 2 s, antes de o HB seguinte atualizar "usados"
    for nome, props in (("controlo", {}), ("semReserva", {"falha.semReserva": "true"})):
        # MARGEM_BYTES = 0: com a margem de 64 KB, a sobre-reserva cabia sempre na margem e não se via nada
        raiz, l, reps = montar(f"f1-{nome}", {r: 50_000 for r in "ABCD"}, 18863 if not props else 18864,
                               chunkMaxBytes="16384", margemBytes="0", **props)
        # Os ACK chegam em ~20 ms e os chunks selam-se de 350 em 350 ms: a janela escolha→ACK, onde a
        # reserva faz falta, nunca se sobrepõe. Para a abrir, as 4 réplicas ficam paradas 3 s (kill -STOP,
        # menos do que SUSPEITA_MS) durante a rajada: os ACK atrasam-se como numa rede lenta.
        def lentas():
            time.sleep(0.5)
            for x in reps.values(): sigstop(x)
            time.sleep(3)
            for x in reps.values(): sigcont(x)
        threading.Thread(target=lentas, daemon=True).start()
        l.cmd("rajada 200 10", "Rajada concluída", 60)
        time.sleep(15)
        res = {"quota_rejeicoes": {r: len(x.ev("QUOTA")) for r, x in reps.items()},
               "stores_enviados": len(l.ev("STORE")), "acks": len(l.ev("ACK")),
               "rondas": l.ev("RONDA"), "subreplicado": l.ev("SUBREPLICADO"), "catalogo": [(c["de"], c["ate"], c["replicas"]) for c in l.catalogo()]}
        fechar(l, reps)
        res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()])
        guardar(raiz, res)
        out[nome] = res
    return out


def falha2():
    raiz, l, reps = montar("f2", {r: 8 * MB for r in "ABCD"}, 18871, **{"falha.idEmClaro": "true"})
    for i in range(20): l.cmd(f"registar falha2 {i}", "Registado")
    time.sleep(25)
    res = {"duravel": len(l.ev("DURAVEL")), "acks": len(l.ev("ACK")),
           "hash_errado_nas_replicas": {r: sum("SHA-256 do .bin diferente" in e for e in x.ev("ERRO")) for r, x in reps.items()},
           "subreplicado": l.ev("SUBREPLICADO")[:3], "reparacao": len(l.ev("REPARACAO")),
           "copias": estado_copias(l)}
    fechar(l, reps)
    res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()])
    guardar(raiz, res)
    return res


def falha3():
    raiz = pasta_limpa("f3")
    l = Lider(raiz / "lider", 18881)
    reps = {}
    for rid in "ABC":
        reps[rid] = Replica(raiz / "replicas", rid, 18881, 8 * MB, l.token())
    reps["D"] = Replica(raiz / "replicas", "D", 18881, 30 * MB, l.token(), falha="ack-antes")   # mais espaço: escolhida quase sempre
    assert esperar(lambda: len([x for x in l.ev("ESTADO") if "NOVA -> VIVA" in x]) == 4, 30)
    t0 = time.time()
    for i in range(30): l.cmd(f"registar falha3 {i}", "Registado")
    assert esperar(lambda: any(a.endswith(" D") for a in l.ev("ACK")), 30)
    time.sleep(2)
    cat = l.catalogo()
    res = {"catalogo_logo_apos": [(c["de"], c["ate"], c["replicas"], c["estado"]) for c in cat],
           "D_tem_ficheiros": [p.name for p in reps["D"].dados.glob("*.bin")],
           "D_vivo": reps["D"].p.poll() is None}
    reais = min(sum(1 for r in c["replicas"] if r != "D") for c in cat)
    res["menor_copias_reais"] = reais
    assert esperar(lambda: l.ev("REPARACAO"), 60)
    time.sleep(6)
    res["morta"] = [x for x in l.ev_t("ESTADO") if x[1].startswith("D ") and x[1].endswith("MORTA")]
    res["morta_s"] = round(res["morta"][0][0] - t0, 1) if res["morta"] else None
    res["reparacao"] = l.ev("REPARACAO")
    res["reparacao_s"] = round(l.ev_t("REPARACAO")[0][0] - t0, 1)
    res["copias_final"] = estado_copias(l)
    fechar(l, reps)
    res["arquivocheck"] = arquivo_check(raiz, l.pasta, [x.dados for x in reps.values()])
    guardar(raiz, res)
    return res


def falha4(paragem=10):
    out = {}
    for nome, props in (("controlo", {}), ("soVivas", {"falha.soVivas": "true"})):
        raiz, l, reps = montar(f"f4-{nome}-{paragem}s", {r: 8 * MB for r in "ABCD"}, 18891 + (1 if props else 0) + 2 * (paragem != 10), **props)
        l.cmd("rajada 300 0", "Rajada concluída", 60)
        time.sleep(12)
        assert esperar(lambda: (estado_copias(l) or (1,))[0] == 0, 60, 1)
        n0 = len(l.ev("REPARACAO"))
        t0 = time.time()
        sigstop(reps["B"])
        time.sleep(paragem)
        sigcont(reps["B"])
        time.sleep(25)
        ev = [x for x in l.ev_t("ESTADO") if x[1].startswith("B ") and x[0] >= t0]
        res = {"paragem_s": paragem, "estados_B": [(round(t - t0, 1), r) for t, r in ev],
               "reparacoes_durante": len(l.ev("REPARACAO")) - n0,
               "reparacoes": [(round(t - t0, 1), r[:12] + "…" + r[64:]) for t, r in l.ev_t("REPARACAO") if t >= t0],
               "excesso_removido": [(round(t - t0, 1), r[:12] + "…" + r[64:]) for t, r in l.ev_t("REMOVIDO") if t >= t0],
               "copias_final": estado_copias(l)}
        fechar(l, reps)
        guardar(raiz, res)
        out[nome] = res
    return out


def falha6():
    import base64
    raiz, l, reps = montar("f6", {r: 8 * MB for r in "ABCD"}, 18899, **{"falha.nonceZero": "true"})
    l.cmd("rajada 300 0", "Rajada concluída", 60)
    time.sleep(12)
    sel = l.pasta / "selados"
    hdrs = [p.read_text().strip().split(";") for p in sel.glob("*.hdr")]
    res = {"chunks": len(hdrs), "nonces": sorted({h[2] for h in hdrs}), "salts_distintos": len({h[1] for h in hdrs})}
    bins = sorted(sel.glob("*.bin"))
    a, b = bins[0].read_bytes(), bins[1].read_bytes()
    x = bytes(i ^ j for i, j in zip(a, b))
    res["xor_dos_dois_textos_cifrados_parece_texto"] = sum(32 <= c < 127 for c in x[:2000]) / 2000
    r = l.cmd("recuperar 1 300", "RECUPERADOS", 60)
    res["recuperar"] = r
    fechar(l, reps)
    guardar(raiz, res)
    return res


if __name__ == "__main__":
    todos = {}
    for nome in sys.argv[1:]:
        fn, *a = nome.split(":")
        print("=====", nome); sys.stdout.flush()
        try:
            r = globals()[fn](*[int(x) if x.isdigit() else x for x in a])
        except Exception as e:
            import traceback; traceback.print_exc()
            r = {"erro": repr(e)}
        todos[nome] = r
        json.dump(todos, open(BASE / f"todos-{os.getpid()}.json", "w"), indent=1, ensure_ascii=False, default=str)
