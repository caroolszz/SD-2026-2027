package tpf;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/**
 * O mesmo líder ({@link Lider}) mas comandado pela consola em vez do Discord. Serve para as
 * experiências sem depender do bot (mesmos métodos que o {@link LeaderBot} chama).
 *
 * <pre>
 *   mvn -q compile exec:java "-Dexec.mainClass=tpf.LiderConsola" "-Dtpf.dir=dados-lider"
 *
 *   token                      ≈ /replica-token
 *   estado                     ≈ /estado
 *   registar &lt;texto&gt;           ≈ /registar
 *   rajada &lt;n&gt; [intervaloMs]   ≈ /rajada
 *   remover &lt;id&gt;               ≈ /replica-remover
 *   recuperar &lt;de&gt; &lt;ate&gt;      ≈ /recuperar   (E2-04)
 *   config r &lt;n&gt;              ≈ /config r    (E2-04)
 *   sair
 * </pre>
 */
public final class LiderConsola {

    private LiderConsola() {}

    public static void main(String[] args) throws Exception {
        Lider lider;
        try {
            lider = Lider.abrir(Path.of(Wire.PASTA), Wire.PORTO);
        } catch (IOException | RuntimeException e) {
            System.err.println("Arranque recusado: " + e.getMessage());
            System.exit(1);
            return;
        }
        Runtime.getRuntime().addShutdownHook(new Thread(lider::close, "paragem"));
        System.out.println("Líder pronto (hub no porto " + lider.hub().getPort() + "). Comandos: token, estado, "
                + "registar <texto>, rajada <n> [intervaloMs], remover <id>, recuperar <de> <ate>, config r <n>, sair");

        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String linha;
        while ((linha = in.readLine()) != null) {
            linha = linha.strip();
            if (linha.isEmpty()) continue;
            String[] p = linha.split("\\s+", 2);
            try {
                switch (p[0]) {
                    case "token" -> System.out.println("TOKEN " + lider.gerarToken());
                    case "estado" -> System.out.println(lider.estado());
                    case "registar" -> {
                        if (p.length < 2) throw new IllegalArgumentException("registar <texto>");
                        System.out.println("Registado com LSN " + lider.registar("consola", "arquivo", p[1]).lsn());
                    }
                    case "rajada" -> {
                        if (p.length < 2) throw new IllegalArgumentException("rajada <n> [intervaloMs]");
                        String[] q = p[1].split("\\s+");
                        int n = Integer.parseInt(q[0]);
                        long intervalo = q.length > 1 ? Long.parseLong(q[1]) : 0;
                        String marca = "rajada-" + System.currentTimeMillis();
                        long primeiro = -1, ultimo = -1;
                        for (int i = 1; i <= n; i++) {
                            Registo r = lider.registar("consola", "arquivo", LeaderBot.textoSintetico(marca, i, n));
                            if (primeiro < 0) primeiro = r.lsn();
                            ultimo = r.lsn();
                            if (intervalo > 0 && i < n) Thread.sleep(intervalo);
                        }
                        System.out.println("Rajada concluída: " + n + " registos, LSN " + primeiro + "-" + ultimo);
                    }
                    case "recuperar" -> {
                        if (p.length < 2) throw new IllegalArgumentException("recuperar <de> <ate>");
                        String[] q = p[1].split("\\s+");
                        Recovery.Resultado r = lider.recuperar(Long.parseLong(q[0]), Long.parseLong(q[1]));
                        for (Registo x : r.registos()) System.out.println(x.paraLinha());
                        System.out.println("RECUPERADOS " + r.registos().size() + " chunks=" + r.replicaPorChunk()
                                + " integridade=" + r.falhasIntegridade() + " emFalta=" + r.lsnEmFalta());
                    }
                    case "config" -> {
                        // config r <n>
                        String[] q = p.length < 2 ? new String[0] : p[1].split("\\s+");
                        if (q.length != 2 || !q[0].equals("r")) throw new IllegalArgumentException("config r <n>");
                        int n = Integer.parseInt(q[1]);
                        if (n < 1 || n > 16) throw new IllegalArgumentException("R tem de estar entre 1 e 16");
                        lider.configR(n);
                        System.out.println("R=" + n);
                    }
                    case "remover" -> {
                        if (p.length < 2) throw new IllegalArgumentException("remover <id>");
                        System.out.println(lider.removerReplica(p[1].strip()) ? "Removida" : "Não existe");
                    }
                    case "sair" -> {
                        System.exit(0);
                        return;
                    }
                    default -> System.out.println("Comando desconhecido: " + p[0]);
                }
            } catch (IllegalArgumentException e) {
                System.out.println("Erro: " + e.getMessage());
            }
        }
        // stdin fechado (ex.: a correr em segundo plano): fica a correr até Ctrl+C
        Thread.currentThread().join();
    }
}
