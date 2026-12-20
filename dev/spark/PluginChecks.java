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

    static final class Keyed implements com.superior.datatunnel.api.ConnectorProvider,
            com.superior.datatunnel.api.UpsertSink {
        private final transient java.sql.Connection db;
        private final demo.Sample sample = new demo.Sample();
        Keyed(java.sql.Connection db) { this.db = db; }
        public String identifier() { return "keyed"; }
        public String sparkLine() { return sample.sparkLine(); }
        public String scalaBinary() { return sample.scalaBinary(); }
        public Class<com.superior.datatunnel.api.model.BaseSinkOption> getOptionClass() {
            return com.superior.datatunnel.api.model.BaseSinkOption.class;
        }
        public void sink(org.apache.spark.sql.Dataset<org.apache.spark.sql.Row> rows,
                         com.superior.datatunnel.api.DataTunnelContext context) {
            throw new UnsupportedOperationException();
        }
        public Target inspect(String table) throws java.io.IOException {
            var keys = new java.util.TreeMap<Integer,String>();
            try (var rs = db.getMetaData().getPrimaryKeys(null,"PUBLIC",table)) {
                while (rs.next()) keys.put(rs.getInt("KEY_SEQ"),rs.getString("COLUMN_NAME"));
                return new Target("v1",java.util.Set.of(List.copyOf(keys.values())));
            } catch (java.sql.SQLException error) { throw new java.io.IOException(error); }
        }
        public void upsert(String table,List<String> keys,org.apache.spark.sql.Dataset<org.apache.spark.sql.Row> rows)
                throws java.io.IOException {
            try (var merge = db.prepareStatement("MERGE INTO ITEMS KEY(ID) VALUES(?,?)")) {
                for (var row: rows.collectAsList()) {
                    merge.setInt(1,row.getInt(0));
                    merge.setString(2,row.getString(1));
                    merge.executeUpdate();
                }
            } catch (java.sql.SQLException error) { throw new java.io.IOException(error); }
        }
    }

    static void keyed(SparkSession spark) throws Exception {
        try (var db = java.sql.DriverManager.getConnection("jdbc:h2:mem:keys");
             var stmt = db.createStatement()) {
            stmt.execute("CREATE TABLE ITEMS(ID INT PRIMARY KEY, LABEL VARCHAR)");
            stmt.execute("INSERT INTO ITEMS VALUES (1,'old')");
            var registry = new ConnectorRegistry(spark.version(), scala.util.Properties.versionNumberString(),
                    List.of(new Keyed(db)));
            var plan = registry.planUpsert("keyed","ITEMS","v1",List.of("ID"));
            if (!plan.keys.equals(List.of("ID"))) throw new AssertionError("lost keys");
            var data = spark.sql("SELECT 1 AS ID, 'new' AS LABEL");
            plan.execute(data);
            try (var result = stmt.executeQuery("SELECT LABEL FROM ITEMS")) {
                if (!result.next() || !"new".equals(result.getString(1)) || result.next())
                    throw new AssertionError("UPSERT failed");
            }
            try {
                registry.planUpsert("keyed","ITEMS","v2",List.of("ID"));
                throw new AssertionError("wrong version");
            } catch (IllegalArgumentException e) { if (!e.getMessage().contains("version")) throw e; }
            stmt.execute("ALTER TABLE ITEMS DROP PRIMARY KEY");
            for (boolean stale : List.of(true,false)) {
                try {
                    if (stale) plan.execute(data);
                    else registry.planUpsert("keyed","ITEMS","v1",List.of("ID"));
                    throw new AssertionError("missing key accepted");
                } catch (IllegalArgumentException e) { if (!e.getMessage().contains("unique key")) throw e; }
            }
        }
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
            for (String extra : List.of("mode='bogus'", "mode='from'")) {
                try {
                    spark.sql("DATATUNNEL SOURCE('sample') OPTIONS(columns=['*'],"+extra+") "
                            + "SINK('log') OPTIONS(numRows=10)").collect();
                    throw new AssertionError("invalid options accepted");
                } catch (IllegalArgumentException e) {
                    if (!e.getMessage().contains(extra.contains("bogus") ? "mode" : "start")) throw e;
                }
            }
            keyed(spark);
            if (registry.source("hive") != registry.source("spark") || registry.source("hive")==null
                    || registry.source("log")!=null || registry.sink("LOG")==null
                    || !registry.capabilities("log").equals(java.util.Set.of("WRITE")))
                throw new AssertionError("legacy directions");
            System.out.println("UPSERT updated=1 missingKey=rejected stale=rejected version=rejected legacy=WRITE");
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
                var fields = sample.options("Source").fields;
                if (help.size()!=fields.size()) throw new AssertionError(help);
                for (var field : fields) {
                    if (help.stream().noneMatch(row -> row.getString(0).equals("Source")
                            && row.getString(1).equals(field.name) && row.getBoolean(2)==field.required
                            && row.getString(3).equals(field.displayDefault())
                            && row.getString(4).equals(field.label+" "+field.constraint())))
                        throw new AssertionError(help);
                }
                spark.sql("DATATUNNEL SOURCE('"+name+"') OPTIONS(columns=['*']) SINK('log') OPTIONS(numRows=10)").collect();
                var table = output.poll(10, TimeUnit.SECONDS);
                if (table == null || !table.replace(" ","").contains("|41|\n|42|")) throw new AssertionError(table);
            }
            System.out.println("PLUGIN names=2 rows=41,42 collision=rejected");
        }
    }
}
