import com.superior.datatunnel.plugin.kafka.util.IcebergForeachBatchFn;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.TableIdentifier;

public class IcebergReplay {
    public static void main(String[] args) {
        var spark=SparkSession.builder().master("local[2]").appName("R02")
            .config("spark.ui.enabled","false")
            .config("spark.sql.shuffle.partitions","2")
            .config("spark.sql.catalog.spark_catalog","org.apache.iceberg.spark.SparkSessionCatalog")
            .config("spark.sql.catalog.spark_catalog.type","hadoop")
            .config("spark.sql.catalog.spark_catalog.warehouse",java.nio.file.Path.of("tables").toUri().toString())
            .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .getOrCreate();
        try {
            var batch=spark.sql("select * from values (1,'A'),(1,'B') as t(id,payload)");
            for (String name:new String[]{"append_test","merge_test"}) {
                spark.sql("create table default."+name+" (id int, payload string) using iceberg");
                var id=TableIdentifier.apply(name,scala.Option.apply("default"));
                boolean append=name.startsWith("append");
                var fn=new IcebergForeachBatchFn(append?"":"id",id,false);
                for (int i=1;i<=2;i++) {
                    fn.call(batch,7L);
                    var rows=spark.table("default."+name).orderBy("payload").collectAsList();
                    System.out.println(name+" attempt="+i+" rows="+rows);
                    if (rows.size()!=(append?2*i:1)) throw new AssertionError(rows);
                    for (int j=0;j<rows.size();j++) {
                        var row=rows.get(j);
                        String value=row.getString(1);
                        if (row.getInt(0)!=1 || !(append?(j<i?"A":"B").equals(value):java.util.List.of("A","B").contains(value)))
                            throw new AssertionError(rows);
                    }
                }
            }
        } finally { spark.stop(); }
    }
}
