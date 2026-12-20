import com.superior.datatunnel.common.util.ConnectorRegistry;
import com.superior.datatunnel.core.DataTunnelSqlParser;
import io.github.melin.jobserver.spark.api.JobServerLogEvent;
import io.github.melin.jobserver.spark.api.LogLevel;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerEvent;
import org.apache.spark.sql.SparkSession;

public class PluginChecks {
    public static class Duplicate extends demo.Sample {
        public String identifier() { return "other"; }
    }

    public static void main(String[] args) throws Exception {
        var sample = new demo.Sample();
        try {
            new ConnectorRegistry(sample.sparkLine()+".0", sample.scalaBinary()+".0", List.of(sample,new Duplicate()));
            throw new AssertionError("collision accepted");
        } catch (IllegalArgumentException expected) {
            String message = expected.getMessage();
            if (!message.contains("demo.Sample") || !message.contains("Duplicate") || !message.contains("demo-read"))
                throw expected;
        }
        try (var spark = SparkSession.builder().master("local[2]").appName("plugins")
                .config("spark.ui.enabled","false")
                .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate()) {
            var registry = ((DataTunnelSqlParser)spark.sessionState().sqlParser()).registry();
            if (!(registry.source("sample") instanceof demo.Sample)
                    || registry.source("sample") != registry.source("DEMO-read")
                    || registry.sink("sample") != null) throw new AssertionError("direction");
            var output = new LinkedBlockingQueue<String>();
            spark.sparkContext().addSparkListener(new SparkListener() {
                @Override public void onOtherEvent(SparkListenerEvent event) {
                    if (event instanceof JobServerLogEvent) {
                        var log = (JobServerLogEvent)event;
                        if (log.getLogLevel()==LogLevel.STDOUT) output.add(log.getMessage());
                    }
                }
            });
            for (String name : List.of("sample","demo-read")) {
                var help = spark.sql("DATATUNNEL HELP SOURCE('"+name+"')").collectAsList();
                if (help.stream().noneMatch(row -> row.getString(1).equals("columns"))) throw new AssertionError(help);
                spark.sql("DATATUNNEL SOURCE('"+name+"') OPTIONS(columns=['*']) SINK('log') OPTIONS(numRows=10)").collect();
                var table = output.poll(10, TimeUnit.SECONDS);
                if (table == null || !table.replace(" ","").contains("|41|\n|42|")) throw new AssertionError(table);
            }
            System.out.println("PLUGIN names=2 rows=41,42 collision=rejected");
        }
    }
}
