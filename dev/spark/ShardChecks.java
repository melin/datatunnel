import java.sql.DriverManager;
import java.util.UUID;
import org.apache.spark.sql.SparkSession;

public class ShardChecks {
    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        String stem = "orders_" + UUID.randomUUID().toString().replace("-", "") + "_";
        try (var db = DriverManager.getConnection("jdbc:mysql://127.0.0.1:" + port + "/m5", "root", "");
             var sql = db.createStatement();
             var spark = SparkSession.builder().master("local[2]").appName("shards")
                     .config("spark.ui.enabled","false")
                     .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate()) {
            try {
                for (int i=1; i<=2; i++) {
                    sql.execute("create table " + stem + i + " (id int primary key)");
                    sql.execute("insert into " + stem + i + " values (1),(" + (i+1) + ")");
                }
                spark.sql("create table merged (id int, dt_meta_table string) using parquet");
                String command = "DATATUNNEL SOURCE('mysql') OPTIONS(host='127.0.0.1',port=" + port
                        + ",username='root',password='',schemaName='m5',tableName='" + stem
                        + "[12]',columns=['id','dt_meta_table']) SINK('hive') OPTIONS(databaseName='default',"
                        + "tableName='merged',writeMode='append')";
                spark.sql(command).collect();
                String read = "select * from merged order by dt_meta_table,id";
                var rows = spark.sql(read).collectAsList();
                if (rows.size()!=4) throw new AssertionError(rows);
                for (int i=0;i<4;i++) {
                    int shard = i/2+1;
                    if (rows.get(i).getInt(0)!=(i%2==0 ? 1 : shard+1)
                            || !rows.get(i).getString(1).equals("`m5`.`"+stem+shard+"`")) throw new AssertionError(rows);
                }
                try {
                    spark.sql(command.replace("[12]", "[89]").replace("'append'", "'overwrite'")).collect();
                    throw new AssertionError("empty match accepted");
                } catch (Exception failure) {
                    if (!failure.toString().contains("没有找到匹配的表")) throw failure;
                }
                if (!spark.sql(read).collectAsList().equals(rows)) throw new AssertionError("target changed");
                System.out.println("PASS shards=2 rows=4 empty=preserved");
            } finally {
                sql.execute("drop table if exists " + stem + "1," + stem + "2");
            }
        }
    }
}
