import com.superior.datatunnel.api.DataSourceType;
import com.superior.datatunnel.api.DataTunnelContext;
import com.superior.datatunnel.common.enums.FileFormat;
import com.superior.datatunnel.plugin.hdfs.*;
import com.superior.datatunnel.plugin.s3.*;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;

public class StorageChecks {
    static void endpoint(S3CommonOption option) {
        option.setEndpoint(System.getenv("M5_ENDPOINT"));
        option.setRegion("us-east-1");
        option.setAccessKey(System.getenv("M5_ACCESS"));
        option.setSecretKey(System.getenv("M5_SECRET"));
        option.getProperties().put("fs.s3a.path.style.access","true");
        option.getProperties().put("fs.s3a.connection.ssl.enabled","false");
    }

    public static void main(String[] args) throws Exception {
        boolean hdfs = args[0].matches("hdfs://(localhost|127\\.0\\.0\\.1):[0-9]+");
        if (!hdfs && (!args[0].equals("s3a://dt-m5")
                || !System.getenv("M5_ENDPOINT").matches("http://127\\.0\\.0\\.1:[0-9]+")))
            throw new IllegalArgumentException("local test endpoints only");
        try (var spark = SparkSession.builder().master("local[2]").appName("storage")
                .config("spark.ui.enabled","false").getOrCreate()) {
            var input = spark.sql("select * from values ('1','订单,一'),('2','B') as t(id,caption)").repartition(2);
            var context = new DataTunnelContext();
            context.setSourceType(hdfs ? DataSourceType.HDFS : DataSourceType.S3);
            context.setSinkType(context.getSourceType());
            if (!hdfs && args.length>1) {
                context.setSourceType(DataSourceType.MINIO);
                context.setSinkType(DataSourceType.MINIO);
            }
            if (!hdfs) {
                for (DataSourceType alias : List.of(DataSourceType.MINIO, DataSourceType.OSS)) {
                    var negative = new DataTunnelContext();
                    negative.setSinkType(alias);
                    var sink = new S3DataTunnelSinkOption();
                    sink.setPath(args[0]+"/must-not-write-"+UUID.randomUUID());
                    sink.setRegion("us-east-1");
                    sink.setFormat(FileFormat.CSV);
                    negative.setSinkOption(sink);
                    try {
                        new S3DataTunnelSink().sink(input,negative);
                        throw new AssertionError("endpoint fallback");
                    } catch (Exception expected) {
                        if (!expected.toString().contains("requires an explicit endpoint")) throw expected;
                    }
                }
            }
            for (var format : List.of(FileFormat.CSV, FileFormat.PARQUET, FileFormat.TEXT)) {
                var dir = new Path(args[0]+"/orders-"+UUID.randomUUID());
                String path = dir.toString();
                var shared = spark.sparkContext().hadoopConfiguration();
                var conf = new org.apache.hadoop.conf.Configuration(shared);
                if (!hdfs) {
                    conf.set("fs.s3a.endpoint",System.getenv("M5_ENDPOINT"));
                    conf.set("fs.s3a.access.key",System.getenv("M5_ACCESS"));
                    conf.set("fs.s3a.secret.key",System.getenv("M5_SECRET"));
                    conf.set("fs.s3a.endpoint.region","us-east-1");
                    conf.set("fs.s3a.connection.ssl.enabled","false");
                    conf.set("fs.s3a.path.style.access","true");
                }
                try {
                    org.apache.spark.sql.Dataset<org.apache.spark.sql.Row> actual;
                    if (hdfs) {
                        var sink = new HdfsDataTunnelSinkOption();
                        sink.setPath(path);
                        sink.setFileCount(1);
                        sink.setFormat(format);
                        context.setSinkOption(sink);
                        new HdfsDataTunnelSink().sink(input,context);
                        var source = new HdfsDataTunnelSourceOption();
                        source.setPaths(new String[]{path});
                        source.setFormat(format);
                        context.setSourceOption(source);
                        actual = new HdfsDataTunnelSource().read(context);
                    } else {
                        var sink = new S3DataTunnelSinkOption();
                        endpoint(sink);
                        sink.setPath(path);
                        sink.setFileCount(1);
                        sink.setFormat(format);
                        context.setSinkOption(sink);
                        new S3DataTunnelSink().sink(input,context);
                        var source = new S3DataTunnelSourceOption();
                        endpoint(source);
                        source.setPaths(new String[]{path});
                        source.setFormat(format);
                        context.setSourceOption(source);
                        actual = new S3DataTunnelSource().read(context);
                    }
                    if (!hdfs && System.getenv("M5_ENDPOINT").equals(shared.get("fs.s3a.endpoint")))
                        throw new AssertionError("endpoint leaked");
                    var files=dir.getFileSystem(conf).listStatus(dir, p->p.getName().startsWith("part-"));
                    if (format==FileFormat.TEXT || files.length!=1
                            || !java.util.Arrays.equals(actual.columns(),input.columns())
                            || !actual.orderBy("id").collectAsList().equals(input.orderBy("id").collectAsList()))
                        throw new AssertionError(path);
                    System.out.println("PASS "+context.getSourceType()+" "+format+" files=1 rows=2");
                } catch (Exception failure) {
                    if (format!=FileFormat.TEXT || !failure.toString().toLowerCase().contains("single column")
                            || dir.getFileSystem(conf).exists(new Path(dir,"_SUCCESS"))) throw failure;
                    System.out.println("PASS TEXT rejected");
                } finally {
                    dir.getFileSystem(conf).delete(dir,true);
                }
            }
        }
    }
}
