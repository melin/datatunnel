import com.fasterxml.jackson.databind.ObjectMapper;
import com.superior.datatunnel.core.SparkJobs;
import com.superior.datatunnel.sdk.*;
import java.math.BigDecimal;
import java.nio.file.*;
import java.sql.*;
import java.time.LocalDateTime;
import java.util.*;
import org.apache.spark.sql.SparkSession;

/** Only synthetic data in a fresh working directory. Read back using JDBC, never Spark. */
public class EntryProbe {
    static final ObjectMapper JSON = new ObjectMapper();
    static final List<String> COLUMNS = List.of("id", "amount", "label", "payload", "local_time");
    static final String TYPES = "(id INT, amount DECIMAL(18,4), label VARCHAR, payload VARBINARY, local_time TIMESTAMP(6))";

    static void prepare(Connection db) throws Exception {
        try (var ddl = db.createStatement()) {
            ddl.execute("CREATE TABLE orders" + TYPES);
            ddl.execute("CREATE TABLE orders_stage" + TYPES);
        }
        try (var insert = db.prepareStatement("INSERT INTO orders VALUES(?,?,?,?,?)");
             var input = Files.newBufferedReader(Path.of("input.jsonl"))) {
            String line;
            while ((line = input.readLine()) != null) {
                var row = JSON.readValue(line, String[].class);
                insert.setInt(1, Integer.parseInt(row[0]));
                insert.setBigDecimal(2, row[1] == null ? null : new BigDecimal(row[1]));
                insert.setString(3, row[2]);
                insert.setBytes(4, row[3] == null ? null : Base64.getDecoder().decode(row[3]));
                insert.setObject(5, row[4] == null ? null : LocalDateTime.parse(row[4]));
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    static void snapshot(Connection db, String entry) throws Exception {
        try (var stmt = db.createStatement();
             var rows = stmt.executeQuery("SELECT id,amount,label,payload,local_time FROM orders_stage");
             var out = Files.newBufferedWriter(Path.of(entry + ".jsonl"), StandardOpenOption.CREATE_NEW)) {
            while (rows.next()) {
                var bytes = rows.getBytes(4);
                var local = rows.getObject(5, LocalDateTime.class);
                out.write(JSON.writeValueAsString(new Object[]{rows.getObject(1), rows.getString(2),
                    rows.getString(3), bytes == null ? null : Base64.getEncoder().encodeToString(bytes),
                    local == null ? null : local.toString()}));
                out.newLine();
            }
        }
        try (var stmt = db.createStatement()) {
            stmt.executeUpdate("DELETE FROM orders_stage");
        }
    }

    public static void main(String[] args) throws Exception {
        String url = "jdbc:h2:file:" + Path.of("orders").toAbsolutePath() + ";DATABASE_TO_LOWER=TRUE";
        try (var db = DriverManager.getConnection(url)) {
            if (args[0].equals("read-cli")) {
                snapshot(db, "cli");
                return;
            }
            prepare(db);
            try (var spark = SparkSession.builder().appName("q2").master("local[2]")
                    .config("spark.ui.enabled","false")
                    .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate()) {
                Files.writeString(Path.of("runtime.json"), JSON.writeValueAsString(Map.of(
                    "spark",spark.version(),"jdk",Runtime.version().feature(),
                    "scala",scala.util.Properties.versionNumberString())));
                SparkJobs.bind(spark, Map.of("crm",new SparkJobs.Endpoint("h2",url,new Properties())),1);
                try {
                    var spec = DataTunnelJobSpec.builder().jobId("orders").option("maxRetries",0)
                        .source(SourceSpec.of("h2").option("tableName","orders").option("syncMode","FULL")
                            .option("columns",COLUMNS).option("datasource","crm"))
                        .sink(SinkSpec.of("h2").option("tableName","orders_stage").option("writeMode","APPEND")
                            .option("columns",COLUMNS).option("datasource","crm")).build();
                    for (String entry : List.of("sql","sdk")) {
                        RunReport report = entry.equals("sql")
                            ? RunReport.fromJson(spark.sql(Files.readString(Path.of("job.sql"))).first().getString(0))
                            : SparkJobs.submit(spark,spec);
                        if (report.state != RunReport.State.SUCCEEDED || report.committedRows != null)
                            throw new AssertionError(entry);
                        Files.writeString(Path.of(entry + ".count"), String.valueOf(report.readRows));
                        snapshot(db,entry);
                    }
                } finally {
                    SparkJobs.unbind(spark);
                }
            }
        }
    }
}
