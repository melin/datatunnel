import io.github.melin.jobserver.spark.api.JobServerLogEvent;
import io.github.melin.jobserver.spark.api.LogLevel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.SparkSession;

/** Local fixtures only. Never execute a statement containing a credential reference. */
public class Replay {
    public static void main(String[] args) throws Exception {
        var output = new LinkedBlockingQueue<String>();
        var spark = SparkSession.builder().master("local[2]").appName("M02")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.extensions", "com.superior.datatunnel.core.DataTunnelExtensions")
                .getOrCreate();
        spark.sparkContext().addSparkListener(new SparkListener() {
            @Override public void onOtherEvent(SparkListenerEvent event) {
                if (event instanceof JobServerLogEvent) {
                    var log = (JobServerLogEvent) event;
                    if (log.getLogLevel() == LogLevel.STDOUT) output.add(log.getMessage());
                }
            }
        });
        int failed = 0;
        try {
            spark.sql("SELECT * FROM VALUES (1,'A'),(2,NULL) AS t(id,name)").createTempView("fixture");
            for (String line : Files.readAllLines(Path.of(args[0])).subList(1, Files.readAllLines(Path.of(args[0])).size())) {
                String[] c = line.split("\t", -1);
                String sql = c[4];
                String actual;
                if (c[2].equals("parse")) {
                    for (String key : new String[]{"DT_USER","DT_PASSWORD"}) {
                        String ref = "${" + key + "}";
                        if (!sql.contains(ref)) throw new IllegalArgumentException(key);
                        sql = sql.replace(ref, UUID.randomUUID().toString());
                    }
                    actual = spark.sessionState().sqlParser().parsePlan(sql).getClass().getSimpleName();
                } else {
                    if (!c[2].equals("run") || sql.contains("${")) throw new IllegalArgumentException(c[0]);
                    spark.sql(sql).collect();
                    String table = output.poll(5, TimeUnit.SECONDS);
                    if (table == null) throw new AssertionError("missing log result " + c[0]);
                    actual = table.lines().filter(s -> s.startsWith("|"))
                            .map(s -> Arrays.stream(s.substring(1,s.length()-1).split("\\|",-1))
                                    .map(String::trim).collect(Collectors.joining(",")))
                            .collect(Collectors.joining(";"));
                }
                System.out.println(c[0]+" "+c[2]+" "+actual);
                if (!actual.equals(c[3])) failed++;
            }
            if (failed > 0) throw new AssertionError(failed + " mismatches");
        } finally {
            spark.stop();
        }
    }
}
