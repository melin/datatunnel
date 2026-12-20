import com.superior.datatunnel.core.JdbcRead;
import com.superior.datatunnel.core.SparkJobs;
import com.superior.datatunnel.sdk.JobSql;
import java.sql.DriverManager;
import java.util.*;
import org.apache.spark.sql.SparkSession;

public class RangeChecks {
    public static void main(String[] args) throws Exception {
        String in="jdbc:h2:mem:ranges;DATABASE_TO_LOWER=TRUE";
        String out="jdbc:h2:mem:target;DATABASE_TO_LOWER=TRUE";
        var props = new Properties();
        try (var src=DriverManager.getConnection(in); var dst=DriverManager.getConnection(out);
             var write=src.createStatement(); var check=dst.createStatement();
             var spark=SparkSession.builder().master("local[2]").appName("ranges")
                     .config("spark.ui.enabled","false").getOrCreate()) {
            write.execute("CREATE TABLE events(id INT, amount DECIMAL(12,2), shard BIGINT)");
            write.execute("INSERT INTO events VALUES(1,2,NULL),(2,3,-10),(3,4,0),(4,5,10),"
                    +"(5,6,20),(6,7,30),(7,8,40),(8,9,400),(9,10,12),(10,1,NULL)");
            check.execute("CREATE TABLE orders_stage(id INT PRIMARY KEY,amount DECIMAL(12,2))");
            SparkJobs.bind(spark,Map.of("crm",new SparkJobs.Endpoint("h2",in,props,4,true),
                    "dst",new SparkJobs.Endpoint("h2",out,props)),1);
            String start = "DATATUNNEL OPTIONS(jobId='ranges') SOURCE('h2') OPTIONS(datasource='crm',"
                    +"columns=['id','amount'],";
            String end = ") SINK('h2') OPTIONS(datasource='dst',tableName='orders_stage',columns=['id','amount'])";
            String table="tableName='events',windowColumn='amount',windowStart=2,windowEnd=10";
            String range=table+",partitionColumn='shard',lowerBound=0,upperBound=40,parallelism=4";
            String query="query='SELECT id, amount FROM events WHERE amount >= 2 AND amount < 10'";
            var expected=List.of("1=2.00","2=3.00","3=4.00","4=5.00","5=6.00","6=7.00","7=8.00","8=9.00");
            for (String input: List.of(table,range,query)) {
                var spec=JobSql.parse(start+input+end);
                int count=input.equals(range) ? 4 : 1;
                if (SparkJobs.plan(spec).parallelism!=count ||
                        new JdbcRead(spec.source.options).read(spark,in,"events",props).rdd().getNumPartitions()!=count)
                    throw new AssertionError("partition count");
                var report=SparkJobs.submit(spark,spec);
                var actual=JobChecks.rows(dst);
                if (!actual.equals(expected) || report.readRows!=8L) throw new AssertionError(actual);
                check.executeUpdate("DELETE FROM orders_stage");
            }
            for (String bad:List.of(range.replace("upperBound=40","upperBound=0"),
                    range.replace("parallelism=4","parallelism=5"),query+",partitionColumn='id'",query+",tableName='events'")) {
                try {
                    SparkJobs.submit(spark, JobSql.parse(start+bad+end));
                    throw new AssertionError("invalid range");
                } catch (IllegalArgumentException expectedError) {
                    if (!JobChecks.rows(dst).isEmpty()) throw expectedError;
                }
            }
            System.out.println("RANGE partitions=1/4/1 rows=8 nulls=1 duplicates=0");
        }
    }
}
