import java.sql.*;
import java.util.*;
import org.apache.spark.sql.SparkSession;
import com.superior.datatunnel.api.*;
import com.superior.datatunnel.plugin.jdbc.*;

public class OracleBounds {
    public static void main(String[] args) throws Exception {
        var spark=SparkSession.builder().master("local[4]").appName("R05")
            .config("spark.ui.enabled","false").getOrCreate();
        String url="jdbc:oracle:thin:@//127.0.0.1:"+args[0]+"/FREEPDB1";
        String password=System.getenv("APP_USER_PASSWORD");
        var option=new JdbcDataTunnelSourceOption();
        option.setJdbcUrl(url);
        option.setUsername("DT_READER");
        option.setPassword(password);
        option.setSchemaName("DT_READER");
        option.setTableName("DT_FIXTURE");
        option.setColumns(new String[]{"ID"});
        option.setPartitionRecordCount(10000);
        option.setDataSourceType(DataSourceType.ORACLE);
        var context=new DataTunnelContext();
        context.setSparkSession(spark);
        context.setSourceOption(option);
        context.setSourceType(DataSourceType.ORACLE);
        try (var c=DriverManager.getConnection(url,"DT_READER",password); var s=c.createStatement()) {
            s.execute("create table DT_FIXTURE (id number(10) primary key)");
            for (int size:new int[]{40000,0,1}) {
                s.execute("truncate table DT_FIXTURE");
                if (size>0) s.execute("insert into DT_FIXTURE select level from dual connect by level <= "+size);
                var expected=new HashSet<Long>();
                long lo=Long.MAX_VALUE,hi=Long.MIN_VALUE;
                try (var r=s.executeQuery("select id, ora_hash(rowid) from DT_FIXTURE")) {
                    while (r.next()) {
                        expected.add(r.getLong(1));
                        lo=Math.min(lo,r.getLong(2));
                        hi=Math.max(hi,r.getLong(2));
                    }
                }
                var df=new JdbcDataTunnelSource().read(context);
                var rows=df.select("ID").collectAsList();
                int partitions=df.rdd().getNumPartitions();
                System.out.printf("size=%d bounds=%s..%s expected=%s..%s partitions=%d rows=%d%n",
                    size,option.getLowerBound(),option.getUpperBound(),size==0?null:lo,size==0?null:hi,partitions,rows.size());
                if (expected.size()!=size || rows.size()!=size || partitions!=(size==40000?4:1)
                    || !Objects.equals(option.getLowerBound(),size==0?null:Long.toString(lo))
                    || !Objects.equals(option.getUpperBound(),size==0?null:Long.toString(hi)))
                    throw new AssertionError("bounds or size");
                for (var row: rows) if (!expected.remove(((Number)row.get(0)).longValue()))
                    throw new AssertionError("duplicate or unexpected key");
                if (!expected.isEmpty()) throw new AssertionError("missing keys");
            }
        } finally { spark.stop(); }
    }
}
