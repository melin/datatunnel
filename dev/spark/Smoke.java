import com.superior.datatunnel.core.DataTunnelExtensions;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

public class Smoke {
    private static String artifact() {
        return DataTunnelExtensions.class.getProtectionDomain().getCodeSource().getLocation().toString();
    }

    public static void main(String[] args) throws Exception {
        try (var spark = SparkSession.builder().master("local[2]").appName("smoke")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.extensions", DataTunnelExtensions.class.getName()).getOrCreate()) {
            String driver = artifact();
            String executor = JavaSparkContext.fromSparkContext(spark.sparkContext())
                    .parallelize(List.of(1), 1).map(i -> artifact()).first();
            if (!driver.equals(executor) || !driver.contains("-spark-" + args[0] + "_")
                    || !spark.version().startsWith(args[0] + ".")) throw new AssertionError(driver);
            System.out.println("driver=" + driver + " executor=" + executor);
            if (spark.sql("SELECT 42").first().getInt(0) != 42) throw new AssertionError();
            var help = spark.sql("DATATUNNEL HELP SOURCE('hive')").collectAsList();
            if (help.isEmpty() || help.get(0).size() != 5 || !"Source".equals(help.get(0).getString(0)))
                throw new AssertionError("HELP output");
            var src = Files.createDirectory(Path.of("src"));
            var dest = Files.createDirectory(Path.of("dest"));
            String keys = "1\n2\n3\n";
            Files.writeString(src.resolve("keys.txt"), keys);
            spark.sql("DISTCP OPTIONS(srcPaths=['" + src.toUri() + "'],destPath='" + dest.toUri()
                    + "',overwrite=true)").collect();
            try (var paths = Files.walk(dest)) {
                var files = paths.filter(p -> p.endsWith("keys.txt")).toArray(Path[]::new);
                if (files.length != 1 || !keys.equals(Files.readString(files[0])))
                    throw new AssertionError("DistCp keys");
            }
            String record = "SMOKE " + spark.version() + " " + Runtime.version().feature()
                    + " " + org.apache.hadoop.util.VersionInfo.getVersion() + " " + scala.util.Properties.versionNumberString();
            // Spark can interleave executor diagnostics with stdout before the newline.
            if (args.length == 2) {
                Files.writeString(Path.of(args[1]), record + "\n", java.nio.file.StandardOpenOption.CREATE_NEW);
            }
            System.out.println(record);
        }
    }
}
