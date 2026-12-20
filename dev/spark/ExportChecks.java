import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.spark.sql.SparkSession;

public class ExportChecks {
    public static void main(String[] args) throws Exception {
        try (var spark = SparkSession.builder().master("local[2]").appName("export")
                .config("spark.ui.enabled","false")
                .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate()) {
            spark.sql("select * from values ('A,北'),('B&<南>') as t(caption) order by caption")
                    .coalesce(1).createTempView("ordered");
            String command = "EXPORT TABLE ordered TO '" + Path.of("ordered").toAbsolutePath() + ".";
            Path old = Path.of("ordered.unsupported");
            Files.writeString(old,"keep");
            try {
                spark.sql(command+"unsupported'").collect();
                throw new AssertionError("unknown extension accepted");
            } catch (Exception bad) {
                if (!bad.toString().contains("仅支持导出文件格式") || !"keep".equals(Files.readString(old))) throw bad;
            }
            for (String format : new String[]{"csv","json","txt","xlsx"}) spark.sql(command+format+"'").collect();
            System.out.println("PASS exports");
        }
    }
}
