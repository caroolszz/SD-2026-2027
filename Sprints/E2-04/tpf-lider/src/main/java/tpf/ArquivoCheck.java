package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Ferramenta de análise (E2-04): lê só ficheiros e escreve um relatório com seis secções.
 *
 * <pre>
 *   ArquivoCheck &lt;pastaLider&gt; &lt;pastaReplica&gt;... [falhas.txt] [--referencia &lt;pastaLiderAntes&gt;]
 * </pre>
 *
 * <ul>
 *   <li>&lt;pastaReplica&gt;: a pasta dados-&lt;id&gt; (ou a pasta que a contém); o id vem do nome.
 *       O eventos-&lt;id&gt;.txt é procurado ao lado de dados-&lt;id&gt;.</li>
 *   <li>falhas.txt: linhas &lt;replica&gt;;&lt;instante ISO-8601&gt; (o instante em que a réplica foi falhada).</li>
 *   <li>--referencia: cópia da pasta do líder de uma execução de referência (registos.log e
 *       eventos-lider.txt de antes da falha). Sem ela, a referência é o próprio registos.log final.</li>
 * </ul>
 */
public final class ArquivoCheck {

    private ArquivoCheck() {}

    /** Uma réplica analisada. */
    private record Rep(String id, Path dados, Path eventos) {}

    /** Linha de eventos: instante;EVENTO;campos... */
    private record Ev(Instant t, String tipo, String[] campos, String resto) {}

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [--referencia <pastaLiderAntes>]");
            System.exit(2);
        }
        Path lider = Path.of(args[0]);
        Path referencia = null, falhas = null;
        List<Rep> reps = new ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            if (args[i].equals("--referencia")) { referencia = Path.of(args[++i]); continue; }
            Path p = Path.of(args[i]);
            if (Files.isRegularFile(p)) { falhas = p; continue; }
            reps.add(replica(p));
        }
        System.out.print(relatorio(lider, reps, falhas, referencia));
    }

    private static Rep replica(Path p) throws IOException {
        Path dados = p;
        if (!p.getFileName().toString().startsWith("dados-")) {
            try (Stream<Path> s = Files.list(p)) {
                dados = s.filter(x -> x.getFileName().toString().startsWith("dados-")).findFirst().orElse(p);
            }
        }
        String id = dados.getFileName().toString().replaceFirst("^dados-", "");
        return new Rep(id, dados, dados.resolveSibling("eventos-" + id + ".txt"));
    }

    static String relatorio(Path lider, List<Rep> reps, Path falhas, Path referencia) throws IOException {
        StringBuilder o = new StringBuilder();
        List<Ev> evLider = eventos(lider.resolve(Wire.FICHEIRO_EVENTOS));
        int r = rFinal(evLider);
        // chunkId -> réplicas que o têm DE FACTO: .bin e .hdr presentes e SHA-256(.bin) = chunkId
        Map<String, Set<String>> temDeFacto = new TreeMap<>();
        Map<String, Set<String>> corrompidos = new TreeMap<>();   // presentes mas com o hash errado
        for (Rep rep : reps) for (String c : chunks(rep.dados())) {
            boolean ok = ChunkCrypto.sha256Hex(Files.readAllBytes(rep.dados().resolve(c + Sealed.EXT_BIN))).equals(c);
            (ok ? temDeFacto : corrompidos).computeIfAbsent(c, k -> new TreeSet<>()).add(rep.id());
        }
        Map<String, EntradaCatalogo> catalogo = new LinkedHashMap<>();
        Path cat = lider.resolve(Wire.FICHEIRO_CATALOGO);
        if (Files.exists(cat)) for (String l : Files.readAllLines(cat)) if (!l.isBlank()) {
            EntradaCatalogo e = EntradaCatalogo.deLinha(l);
            catalogo.put(e.chunkId(), e);
        }

        // 1. Durabilidade ------------------------------------------------------------
        o.append("== 1. Durabilidade ==\n");
        // um LSN só conta como presente se o registo final for o MESMO (depois de uma recuperação o
        // líder volta a usar os LSN perdidos para registos novos)
        Map<Long, String> finaisTexto = registos(lider.resolve(Wire.FICHEIRO_REGISTOS));
        Path pastaRef = referencia != null ? referencia : lider;
        Map<Long, String> refTexto = registos(pastaRef.resolve(Wire.FICHEIRO_REGISTOS));
        TreeSet<Long> ref = new TreeSet<>(refTexto.keySet());
        TreeSet<Long> finais = new TreeSet<>();
        for (Map.Entry<Long, String> e : finaisTexto.entrySet()) {
            if (!refTexto.containsKey(e.getKey()) || refTexto.get(e.getKey()).equals(e.getValue())) finais.add(e.getKey());
        }
        List<Ev> evRef = referencia != null ? eventos(referencia.resolve(Wire.FICHEIRO_EVENTOS)) : evLider;
        // reparações e integridade: os eventos do líder de referência (antes da falha) e do final
        List<Ev> evTodos = new ArrayList<>(evLider);
        if (referencia != null) evTodos.addAll(0, evRef);
        Map<String, long[]> seladoIntervalo = new LinkedHashMap<>();
        Set<String> duravel = new TreeSet<>();
        for (Ev e : evRef) {
            if (e.tipo().equals("SELADO")) {
                String id = valor(e.resto(), "chunkId=");
                String[] lsn = valor(e.resto(), "lsn=").split("-");
                seladoIntervalo.put(id, new long[]{Long.parseLong(lsn[0]), Long.parseLong(lsn[1])});
            } else if (e.tipo().equals("DURAVEL")) {
                duravel.add(e.resto().split(" ")[0]);
            }
        }
        List<Long> nuncaSelados = new ArrayList<>(), semDuravel = new ArrayList<>(), duraveisPerdidos = new ArrayList<>();
        for (long l : ref) {
            if (finais.contains(l)) continue;
            String chunk = null;
            for (Map.Entry<String, long[]> s : seladoIntervalo.entrySet()) {
                if (l >= s.getValue()[0] && l <= s.getValue()[1]) { chunk = s.getKey(); break; }
            }
            if (chunk == null) nuncaSelados.add(l);
            else if (duravel.contains(chunk)) duraveisPerdidos.add(l);
            else semDuravel.add(l);
        }
        o.append("referência: ").append(pastaRef).append(" — ").append(ref.size()).append(" registos")
                .append(ref.isEmpty() ? "" : " (LSN " + ref.first() + "-" + ref.last() + ")").append('\n');
        o.append("registos.log final: ").append(finaisTexto.size()).append(" registos")
                .append(finaisTexto.isEmpty() ? "" : " (LSN " + new TreeSet<>(finaisTexto.keySet()).first() + "-"
                        + new TreeSet<>(finaisTexto.keySet()).last() + ")").append('\n');
        o.append("em falta — nunca selados: ").append(nuncaSelados.size()).append(' ').append(intervalos(nuncaSelados)).append('\n');
        o.append("em falta — selados sem DURAVEL: ").append(semDuravel.size()).append(' ').append(intervalos(semDuravel)).append('\n');
        o.append("em falta — DURÁVEIS (não deviam existir): ").append(duraveisPerdidos.size()).append(' ')
                .append(intervalos(duraveisPerdidos)).append('\n');

        // 2. Replicação final --------------------------------------------------------
        o.append("\n== 2. Replicação final (R=").append(r).append(") ==\n");
        int menos = 0, igual = 0, mais = 0, diferentes = 0;
        for (EntradaCatalogo e : catalogo.values()) {
            Set<String> facto = temDeFacto.getOrDefault(e.chunkId(), Set.of());
            Set<String> noCat = new TreeSet<>(e.replicas());
            if (facto.size() < r) menos++;
            else if (facto.size() == r) igual++;
            else mais++;
            boolean bate = facto.equals(noCat);
            if (!bate) diferentes++;
            Set<String> mau = corrompidos.getOrDefault(e.chunkId(), Set.of());
            o.append(String.format(Locale.ROOT, "%s LSN %d-%d  de facto %s  catálogo %s%s%s%n", e.chunkId().substring(0, 12),
                    e.lsnDe(), e.lsnAte(), facto, noCat, bate ? "" : "  ≠", mau.isEmpty() ? "" : "  hash errado em " + mau));
        }
        int orfaos = 0;
        for (String c : temDeFacto.keySet()) if (!catalogo.containsKey(c)) orfaos++;
        int nCorrompidos = 0;
        for (Set<String> x : corrompidos.values()) nCorrompidos += x.size();
        o.append("cópias com hash errado (não contam como cópias): ").append(nCorrompidos).append('\n');
        o.append("chunks no catálogo: ").append(catalogo.size()).append(" — < R: ").append(menos).append(" · = R: ")
                .append(igual).append(" · > R: ").append(mais).append(" · catálogo ≠ réplicas: ").append(diferentes)
                .append(" · chunks nas réplicas fora do catálogo: ").append(orfaos).append('\n');

        // 3. Ocupação ----------------------------------------------------------------
        o.append("\n== 3. Ocupação ==\n");
        List<Double> pct = new ArrayList<>();
        for (Rep rep : reps) {
            long usados = 0;
            for (String c : chunks(rep.dados())) usados += Files.size(rep.dados().resolve(c + Sealed.EXT_BIN));
            long quota = quota(rep.eventos());
            long rejeicoes = eventos(rep.eventos()).stream().filter(e -> e.tipo().equals("QUOTA")).count();
            double p = quota > 0 ? 100.0 * usados / quota : 0;
            pct.add(p);
            o.append(String.format(Locale.ROOT, "%-6s %10d B / %10d B  %6.2f %%  rejeições QUOTA: %d%n",
                    rep.id(), usados, quota, p, rejeicoes));
        }
        o.append(String.format(Locale.ROOT, "desvio-padrão das percentagens: %.2f pontos%n", desvio(pct)));

        // 4. Reparações --------------------------------------------------------------
        o.append("\n== 4. Reparações ==\n");
        if (falhas == null) {
            o.append("(sem falhas.txt)\n");
        } else {
            List<Ev> reparacoes = evTodos.stream().filter(e -> e.tipo().equals("REPARACAO")).toList();
            for (String l : Files.readAllLines(falhas)) {
                if (l.isBlank()) continue;
                String[] f = l.split(";");
                String rep = f[0].strip();
                Instant falha = Instant.parse(f[1].strip());
                Instant morta = null;
                for (Ev e : evTodos) {
                    if (e.tipo().equals("ESTADO") && e.resto().startsWith(rep + " ") && e.resto().endsWith("-> MORTA")
                            && !e.t().isBefore(falha)) { morta = e.t(); break; }
                }
                Instant proxFalha = null;   // a janela desta falha acaba na falha seguinte
                for (String l2 : Files.readAllLines(falhas)) {
                    if (l2.isBlank()) continue;
                    Instant t2 = Instant.parse(l2.split(";")[1].strip());
                    if (t2.isAfter(falha) && (proxFalha == null || t2.isBefore(proxFalha))) proxFalha = t2;
                }
                Instant primeira = null, ultimoAck = null;
                Set<String> reparados = new TreeSet<>();
                for (Ev e : reparacoes) {
                    if (morta == null || e.t().isBefore(morta) || (proxFalha != null && !e.t().isBefore(proxFalha))) continue;
                    if (primeira == null) primeira = e.t();
                    String chunk = e.campos()[0], destino = e.campos()[2];
                    reparados.add(chunk);
                    for (Ev a : evTodos) {
                        if (a.tipo().equals("ACK") && a.resto().equals(chunk + " " + destino) && !a.t().isBefore(e.t())) {
                            if (ultimoAck == null || a.t().isAfter(ultimoAck)) ultimoAck = a.t();
                            break;
                        }
                    }
                }
                o.append("réplica ").append(rep).append(": falha ").append(falha)
                        .append(" · MORTA ").append(morta == null ? "-" : morta + " (+" + ms(falha, morta) + " ms)")
                        .append(" · 1.ª REPARACAO ").append(primeira == null ? "-" : primeira + " (+" + ms(falha, primeira) + " ms)")
                        .append(" · último ACK ").append(ultimoAck == null ? "-" : ultimoAck + " (+" + ms(falha, ultimoAck) + " ms)")
                        .append(" · chunks reparados: ").append(reparados.size()).append('\n');
            }
        }

        // 5. Zero-knowledge ----------------------------------------------------------
        o.append("\n== 5. Zero-knowledge ==\n");
        Set<String> textos = new TreeSet<>();
        for (Path f : List.of(lider.resolve(Wire.FICHEIRO_REGISTOS), pastaRef.resolve(Wire.FICHEIRO_REGISTOS))) {
            if (!Files.exists(f)) continue;
            for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
                if (l.isBlank()) continue;
                String t = Registo.deLinha(l).texto();
                if (t.length() > 8) textos.add(t);
                for (String palavra : t.split("\\s+")) if (palavra.length() > 8) textos.add(palavra);
            }
        }
        int ficheiros = 0, ocorrencias = 0;
        List<String> exemplos = new ArrayList<>();
        for (Rep rep : reps) {
            List<Path> todos = new ArrayList<>();
            try (Stream<Path> s = Files.walk(rep.dados())) { s.filter(Files::isRegularFile).forEach(todos::add); }
            if (Files.exists(rep.eventos())) todos.add(rep.eventos());
            for (Path f : todos) {
                ficheiros++;
                String conteudo = new String(Files.readAllBytes(f), StandardCharsets.ISO_8859_1);
                for (String t : textos) {
                    String t1 = new String(t.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
                    if (conteudo.contains(t1)) {
                        ocorrencias++;
                        if (exemplos.size() < 5) exemplos.add(f.getFileName() + ": \"" + t + "\"");
                    }
                }
            }
        }
        o.append("ficheiros analisados: ").append(ficheiros).append(" · textos procurados (> 8 caracteres): ")
                .append(textos.size()).append(" · ocorrências de texto em claro: ").append(ocorrencias).append('\n');
        for (String e : exemplos) o.append("  ").append(e).append('\n');

        // 6. Integridade -------------------------------------------------------------
        o.append("\n== 6. Integridade ==\n");
        Map<String, int[]> porReplica = new TreeMap<>();
        for (Ev e : evTodos) {
            int k = e.tipo().equals("INTEGRIDADE") ? 0 : e.tipo().equals("POSSE_FALHOU") ? 1 : -1;
            if (k < 0 || e.campos().length < 2) continue;
            porReplica.computeIfAbsent(e.campos()[1], x -> new int[2])[k]++;
        }
        if (porReplica.isEmpty()) o.append("nenhum evento INTEGRIDADE nem POSSE_FALHOU\n");
        for (Map.Entry<String, int[]> e : porReplica.entrySet()) {
            o.append(e.getKey()).append(": INTEGRIDADE ").append(e.getValue()[0]).append(" · POSSE_FALHOU ")
                    .append(e.getValue()[1]).append('\n');
        }
        return o.toString();
    }

    // ------------------------------------------------------------------

    private static List<Ev> eventos(Path f) throws IOException {
        List<Ev> l = new ArrayList<>();
        if (!Files.exists(f)) return l;
        for (String linha : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            String[] p = linha.split(";", 3);
            if (p.length < 2) continue;
            try {
                String resto = p.length == 3 ? p[2] : "";
                l.add(new Ev(Instant.parse(p[0]), p[1], resto.split(";", -1), resto));
            } catch (RuntimeException ignorada) {
                // linha estranha: não conta
            }
        }
        return l;
    }

    private static int rFinal(List<Ev> ev) {
        int r = Wire.R;
        for (Ev e : ev) {
            if (e.tipo().equals("CATALOGO") && e.resto().contains("R=")) r = Integer.parseInt(valor(e.resto(), "R="));
            if (e.tipo().equals("CONFIG") && e.resto().startsWith("R ")) r = Integer.parseInt(e.resto().split("-> ")[1].strip());
        }
        return r;
    }

    private static String valor(String texto, String chave) {
        int i = texto.indexOf(chave);
        if (i < 0) return "";
        int j = texto.indexOf(' ', i);
        return texto.substring(i + chave.length(), j < 0 ? texto.length() : j);
    }

    private static Map<Long, String> registos(Path f) throws IOException {
        Map<Long, String> m = new TreeMap<>();
        if (!Files.exists(f)) return m;
        for (String l : Files.readAllLines(f, StandardCharsets.UTF_8)) {
            if (l.isBlank()) continue;
            Registo r = Registo.deLinha(l);
            m.put(r.lsn(), r.autor() + "|" + r.texto());
        }
        return m;
    }

    private static List<String> chunks(Path dados) throws IOException {
        List<String> ids = new ArrayList<>();
        if (!Files.isDirectory(dados)) return ids;
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dados, "*" + Sealed.EXT_BIN)) {
            for (Path p : ds) {
                String id = p.getFileName().toString().replace(Sealed.EXT_BIN, "");
                if (Files.exists(dados.resolve(id + Sealed.EXT_HDR))) ids.add(id);
            }
        }
        return ids;
    }

    private static long quota(Path eventos) throws IOException {
        long q = 0;
        for (Ev e : eventos(eventos)) if (e.tipo().equals("ARRANQUE")) q = Long.parseLong(valor(e.resto(), "quota="));
        return q;
    }

    private static double desvio(List<Double> v) {
        if (v.isEmpty()) return 0;
        double m = v.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        return Math.sqrt(v.stream().mapToDouble(x -> (x - m) * (x - m)).sum() / v.size());
    }

    private static long ms(Instant a, Instant b) {
        return b.toEpochMilli() - a.toEpochMilli();
    }

    /** [1, 2, 3, 7] → "1-3, 7". */
    static String intervalos(List<Long> l) {
        if (l.isEmpty()) return "";
        StringBuilder sb = new StringBuilder("(LSN ");
        long ini = l.get(0), ant = ini;
        for (int i = 1; i <= l.size(); i++) {
            if (i < l.size() && l.get(i) == ant + 1) { ant = l.get(i); continue; }
            if (sb.length() > 5) sb.append(", ");
            sb.append(ini == ant ? Long.toString(ini) : ini + "-" + ant);
            if (i < l.size()) ini = ant = l.get(i);
        }
        return sb.append(')').toString();
    }
}
