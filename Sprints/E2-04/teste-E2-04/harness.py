"""Harness das experiências do E2-04: arranca o líder (LiderConsola) e réplicas reais
(ReplicaService) como processos, cada experiência numa pasta limpa."""
import hashlib, json, os, queue, shutil, subprocess, threading, time
from pathlib import Path

L = "/home/claude/ext/libs"
CP_LIDER = f"/tmp/l4:/tmp/jda/out:{L}/jws160.jar:{L}/slf4j-api.jar:{L}/slf4j-simple.jar"
CP_REPLICA = "/tmp/r4"
BASE = Path("/home/claude/work3/teste/runs")
JOPTS = ["-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"]


class Lider:
    def __init__(self, pasta, porto, espera_pronto=20, **props):
        self.pasta, self.porto = Path(pasta), porto
        self.pasta.mkdir(parents=True, exist_ok=True)
        args = ["java", *JOPTS, f"-Dtpf.dir={self.pasta}", f"-Dtpf.porto={porto}"]
        args += [f"-Dtpf.{k}={v}" for k, v in props.items()]
        args += ["-cp", CP_LIDER, "tpf.LiderConsola"]
        self.p = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.q = queue.Queue()
        threading.Thread(target=self._ler, daemon=True).start()
        self.esperar_linha("Líder pronto", espera_pronto)

    def _ler(self):
        for linha in self.p.stdout:
            self.q.put(linha.rstrip("\n"))

    def esperar_linha(self, prefixo, t=30):
        fim = time.time() + t
        while time.time() < fim:
            try:
                l = self.q.get(timeout=0.2)
            except queue.Empty:
                continue
            if l.startswith(prefixo):
                return l
        raise TimeoutError(prefixo)

    def cmd(self, c, espera=None, t=60):
        self.p.stdin.write(c + "\n"); self.p.stdin.flush()
        if espera:
            return self.esperar_linha(espera, t)

    def token(self):
        return self.cmd("token", "TOKEN").split()[1]

    def estado(self):
        while not self.q.empty(): self.q.get()
        self.cmd("estado"); self.cmd("fimfim")
        linhas = []
        while True:
            l = self.q.get(timeout=10)
            if l.startswith("Comando desconhecido: fimfim"):
                return "\n".join(linhas)
            linhas.append(l)

    def eventos(self):
        f = self.pasta / "eventos-lider.txt"
        return f.read_text().splitlines() if f.exists() else []

    def ev(self, tipo):
        return [l.split(";", 2)[2] for l in self.eventos() if l.split(";")[1] == tipo]

    def catalogo(self):
        f = self.pasta / "catalogo.txt"
        out = []
        if f.exists():
            for l in f.read_text().splitlines():
                c = l.split(";")
                out.append(dict(chunkId=c[0], de=int(c[1]), ate=int(c[2]), tam=int(c[3]),
                                replicas=[r for r in c[4].split(",") if r], estado=c[5]))
        return out

    def matar(self):
        self.p.kill(); self.p.wait()

    def ev_t(self, tipo):
        """[(instante, resto)] dos eventos deste tipo."""
        out = []
        for l in self.eventos():
            c = l.split(";", 2)
            if len(c) > 1 and c[1] == tipo:
                out.append((iso(c[0]), c[2] if len(c) > 2 else ""))
        return out

    def parar(self):
        try:
            self.cmd("sair")
            self.p.wait(5)
        except Exception:
            self.matar()


class Replica:
    def __init__(self, raiz, id, porto, quota, token=None, falha=None, **props):
        self.porto, self.quota, self.props, self.falha = porto, quota, props, falha
        self.raiz, self.id = Path(raiz), id
        self.raiz.mkdir(parents=True, exist_ok=True)
        args = ["java"] + ([f"-Dtpf.falha={falha}"] if falha else [])
        args += [f"-Dtpf.{k}={v}" for k, v in props.items()]
        args += ["-cp", CP_REPLICA, "tpf.ReplicaService", id, f"ws://localhost:{porto}", str(quota)]
        if token:
            args.append(token)
        self.log = open(self.raiz / f"consola-{id}.txt", "a")
        self.p = subprocess.Popen(args, cwd=self.raiz, stdout=self.log, stderr=subprocess.STDOUT)

    @property
    def dados(self):
        return self.raiz / f"dados-{self.id}"

    def eventos(self):
        f = self.raiz / f"eventos-{self.id}.txt"
        return f.read_text().splitlines() if f.exists() else []

    def ev(self, tipo):
        return [l.split(";", 2)[2] for l in self.eventos() if l.split(";")[1] == tipo]

    def bins(self):
        return sorted(p for p in self.dados.glob("*.bin") if p.name != "manifesto.bin")

    def matar(self):
        self.p.kill(); self.p.wait()


def esperar(cond, t=30, passo=0.2):
    fim = time.time() + t
    while time.time() < fim:
        if cond():
            return True
        time.sleep(passo)
    return False


def pasta_limpa(nome):
    p = BASE / nome
    shutil.rmtree(p, ignore_errors=True)
    p.mkdir(parents=True)
    return p


def sha_ok(replica):
    """Para cada .bin da réplica: SHA-256 do conteúdo == nome?"""
    res = []
    for b in replica.bins():
        res.append(hashlib.sha256(b.read_bytes()).hexdigest() == b.stem)
    return res


def iso(s):
    from datetime import datetime
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def agora_iso():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def reiniciar(rep):
    """Volta a arrancar uma réplica com os mesmos argumentos (sem token: já está registada)."""
    return Replica(rep.raiz, rep.id, rep.porto, rep.quota, falha=rep.falha, **rep.props)


def montar(nome, quotas, porto, **props):
    """Líder + réplicas {id: quota}; espera que todas fiquem VIVA."""
    raiz = pasta_limpa(nome)
    l = Lider(raiz / "lider", porto, **props)
    reps = {}
    for rid, q in quotas.items():
        reps[rid] = Replica(raiz / "replicas", rid, porto, q, l.token())
    assert esperar(lambda: all(any(x.startswith(r + " NOVA -> VIVA") for x in l.ev("ESTADO")) for r in quotas), 30)
    return raiz, l, reps


def arquivo_check(raiz, lider, reps, falhas=None, referencia=None):
    args = ["java", "-cp", CP_LIDER, "tpf.ArquivoCheck", str(lider), *[str(r) for r in reps]]
    if falhas: args.append(str(falhas))
    if referencia: args += ["--referencia", str(referencia)]
    out = subprocess.run(args, capture_output=True, text=True).stdout
    (Path(raiz) / "arquivocheck.txt").write_text(out)
    return out


def apagar_disco_lider(pasta):
    """Apaga tudo menos master.key e replicas.txt."""
    for p in Path(pasta).iterdir():
        if p.name in ("master.key", "replicas.txt"):
            continue
        shutil.rmtree(p) if p.is_dir() else p.unlink()


def sigstop(rep):
    os.kill(rep.p.pid, 19)


def sigcont(rep):
    os.kill(rep.p.pid, 18)
