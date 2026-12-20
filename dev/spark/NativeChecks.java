import com.superior.datatunnel.core.DataTunnelSqlParser;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.parser.ParseException;

public class NativeChecks {
    // Probe the delegate boundary separately from executing each real statement.
    static String route(SparkSession spark, String sql) throws Exception {
        var called = new IllegalStateException("native delegate");
        var type = org.apache.spark.sql.catalyst.parser.ParserInterface.class;
        var delegate = (org.apache.spark.sql.catalyst.parser.ParserInterface)
                java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                    (proxy,method,params) -> {
                        if (!method.getName().equals("parsePlan") || !sql.equals(params[0]))
                            throw new AssertionError("changed native entry or SQL");
                        throw called;
                    });
        try {
            new DataTunnelSqlParser(spark,delegate).parsePlan(sql);
            return "extension";
        } catch (IllegalStateException error) {
            if (error != called) throw error;
            return "parsePlan";
        }
    }

    static List<String> execute(boolean extended) throws Exception {
        Path dir = Files.createTempDirectory(Path.of("."), "warehouse").toAbsolutePath();
        List<String> facts = new ArrayList<>();
        var builder = SparkSession.builder().appName("native").master("local[2]")
                .config("spark.sql.warehouse.dir",dir.toUri().toString())
                .config("spark.ui.enabled","false");
        if (extended) builder.config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions");
        try (var spark = builder.getOrCreate()) {
            var parser = spark.sessionState().sqlParser();
            if ((parser instanceof DataTunnelSqlParser) != extended) throw new AssertionError("wrong parser");
            var cases = new LinkedHashMap<String,String>();
            cases.put("select", "SELECT 'DATATUNNEL' AS label, 2+3 AS n");
            cases.put("with", "/* DATATUNNEL */ WITH a(x) AS (SELECT 5), b AS "
                    + "(WITH c AS (SELECT x FROM a) SELECT x FROM c) SELECT x FROM b");
            cases.put("create", "CREATE TABLE native_table (id INT, name STRING) USING parquet");
            cases.put("insert", "INSERT INTO native_table VALUES (2,'B'),(1,'A'),(1,'A')");
            cases.put("overwrite", "INSERT OVERWRITE native_table SELECT 3, 'C'");
            cases.put("drop", "DROP TABLE native_table");
            cases.put("invalid","WITH q AS (SELECT 1)\nSELECT * FROM q WHERE )");
            for (var entry : cases.entrySet()) {
                String label = entry.getKey(), sql = entry.getValue();
                String prefix = label + "\t" + (extended ? route(spark,sql) : "parsePlan");
                try {
                    var data = spark.sql(sql);
                    var rows = data.collectAsList();
                    if (label.equals("invalid")) throw new AssertionError("accepted malformed SQL");
                    String state = spark.catalog().tableExists("native_table")
                            ? spark.sql("SELECT * FROM native_table ORDER BY id,name").collectAsList().toString()
                            : "absent";
                    facts.add(prefix+"\t"+data.schema().simpleString()+"\t"+rows+"\t"+state);
                } catch (Exception failed) {
                    if (!label.equals("invalid") || !(failed instanceof ParseException)) throw failed;
                    ParseException error = (ParseException) failed;
                    facts.add(prefix+"\t"+error.start().line().get()+":"+error.start().startPosition().get());
                }
            }
        } finally {
            SparkSession.clearActiveSession();
            SparkSession.clearDefaultSession();
        }
        return facts;
    }

    public static void main(String[] args) throws Exception {
        var nativeFacts = execute(false);
        var extended = execute(true);
        Files.write(Path.of("native.tsv"),nativeFacts);
        Files.write(Path.of("extended.tsv"),extended);
        if (!nativeFacts.equals(extended)) System.err.println("Native SQL differences detected");
        System.out.println("NATIVE " + extended);
    }
}
