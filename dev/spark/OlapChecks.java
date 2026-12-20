import com.superior.datatunnel.api.DataSourceType;
import com.superior.datatunnel.api.DataTunnelContext;
import com.superior.datatunnel.plugin.doris.*;
import com.superior.datatunnel.plugin.starrocks.*;
import java.sql.DriverManager;
import org.apache.spark.sql.SparkSession;

/** Each process owns one database/direction. Use only the disposable m5 schema. */
public class OlapChecks {
    static String env(String name) {
        return java.util.Objects.requireNonNull(System.getenv(name),name);
    }

    public static void main(String[] args) throws Exception {
        boolean doris = args[0].equals("DORIS");
        if (!doris && !args[0].equals("STARROCKS")) throw new IllegalArgumentException();
        String url = "jdbc:mysql://127.0.0.1:" + Integer.parseInt(env("M5_QUERY_PORT")) + "/m5";
        String fe = "127.0.0.1:" + Integer.parseInt(env("M5_HTTP_PORT"));
        String user=env("M5_USER"), password=env("M5_PASSWORD");
        String table="orders_"+java.util.UUID.randomUUID().toString().replace("-","");
        try (var db=DriverManager.getConnection(url,user,password); var sql=db.createStatement();
             var spark=SparkSession.builder().appName("olap").master("local[2]")
                     .config("spark.ui.enabled","false").getOrCreate()) {
            var ctx = new DataTunnelContext();
            ctx.setSourceType(DataSourceType.valueOf(args[0]));
            ctx.setSinkType(ctx.getSourceType());
            sql.execute("create table "+table+" (id int, caption varchar(32)) duplicate key(id) "
                    +"distributed by hash(id) buckets 1 properties (\"replication_num\"=\"1\")");
            try {
                if (args[1].equals("read")) {
                    sql.execute("insert into "+table+" values(1,'A'),(2,'B')");
                    org.apache.spark.sql.Dataset<org.apache.spark.sql.Row> actual;
                    if (doris) {
                        var opt=new DorisDataTunnelSourceOption();
                        opt.setDatabaseName("m5"); opt.setTableName(table); opt.setFeEnpoints(fe);
                        opt.setUsername(user); opt.setPassword(password);
                        ctx.setSourceOption(opt);
                        actual=new DorisDataTunnelSource().read(ctx);
                    } else {
                        var opt=new StarrocksDataTunnelSourceOption();
                        opt.setDatabaseName("m5"); opt.setTableName(table); opt.setFeEnpoints(fe);
                        opt.setUsername(user); opt.setPassword(password); opt.setJdbcUrl(url);
                        ctx.setSourceOption(opt);
                        actual=new StarrocksDataTunnelSource().read(ctx);
                    }
                    var rows=actual.orderBy("id").collectAsList();
                    if (!rows.toString().equals("[[1,A], [2,B]]")) throw new AssertionError(rows);
                } else if (args[1].equals("write")) {
                    var input=spark.sql("select * from values(1,'A'),(2,'B') as t(id,caption)").coalesce(1);
                    if (doris) {
                        var opt=new DorisDataTunnelSinkOption();
                        opt.setDatabaseName("m5"); opt.setTableName(table); opt.setFeEnpoints(fe);
                        opt.setUsername(user); opt.setPassword(password);
                        ctx.setSinkOption(opt);
                        new DorisDataTunnelSink().sink(input,ctx);
                    } else {
                        var opt=new StarrocksDataTunnelSinkOption();
                        opt.setDatabaseName("m5"); opt.setTableName(table); opt.setFeEnpoints(fe);
                        opt.setUsername(user); opt.setPassword(password); opt.setJdbcUrl(url);
                        ctx.setSinkOption(opt);
                        new StarrocksDataTunnelSink().sink(input,ctx);
                    }
                    try (var rows=sql.executeQuery("select id,caption from "+table+" order by id")) {
                        if (!rows.next() || rows.getInt(1)!=1 || !"A".equals(rows.getString(2))
                                || !rows.next() || rows.getInt(1)!=2 || !"B".equals(rows.getString(2))
                                || rows.next()) throw new AssertionError("invalid load");
                    }
                } else throw new IllegalArgumentException();
            } finally { sql.execute("drop table "+table); }
            System.out.println("PASS "+args[0]+" "+args[1]);
        }
    }
}
