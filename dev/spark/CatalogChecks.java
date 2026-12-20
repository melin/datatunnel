import java.nio.file.Path;
import java.sql.DriverManager;
import org.apache.spark.sql.SparkSession;

public class CatalogChecks {
    private static void check(SparkSession spark, String name, int expected) {
        String out = Path.of(name + ".csv").toAbsolutePath().toString();
        spark.sql("EXPORT TABLE " + name + " TO '" + out + "'").collect();
        var rows = spark.read().option("header", "true").csv(out).collectAsList();
        if (rows.size() != 1 || !rows.get(0).getString(0).equals("" + expected))
            throw new AssertionError(name + " returned " + rows);
        System.out.println("PASS " + name + "=" + expected);
    }

    public static void main(String[] args) throws Exception {
        var builder = SparkSession.builder().master("local[2]").appName("catalog")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.extensions", "com.superior.datatunnel.core.DataTunnelExtensions");
        int value = 0;
        for (String name : new String[]{"alpha", "beta"}) {
            String url = "jdbc:h2:mem:" + name + ";DB_CLOSE_DELAY=-1";
            try (var db = DriverManager.getConnection(url); var sql = db.createStatement()) {
                sql.execute("CREATE TABLE FIXTURE AS SELECT " + (++value) + " AS ID");
            }
            String prefix = "spark.sql.catalog." + name;
            builder.config(prefix, "org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog")
                    .config(prefix + ".url", url).config(prefix + ".driver", "org.h2.Driver");
        }
        try (var spark = builder.getOrCreate()) {
            spark.sql("SELECT 3 AS ID").createTempView("FIXTURE");
            check(spark, "alpha.PUBLIC.FIXTURE", 1);
            check(spark, "beta.PUBLIC.FIXTURE", 2);
            check(spark, "FIXTURE", 3);
            try {
                check(spark, "missing.PUBLIC.FIXTURE", -1);
                throw new AssertionError("missing catalog resolved");
            } catch (Exception failure) {
                for (Throwable t = failure; t != null; t = t.getCause()) {
                    if (String.valueOf(t.getMessage()).contains("Cannot resolve missing.PUBLIC.FIXTURE")) {
                        System.out.println("PASS missing.PUBLIC.FIXTURE");
                        return;
                    }
                }
                throw failure;
            }
        }
    }
}
