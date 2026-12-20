import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.spark.sql.SparkSession;

public class KafkaReplay {
    static SparkSession spark;
    static String broker;
    static ExecutorService pool = Executors.newSingleThreadExecutor();

    static String sql(String checkpoint, String target, String extra) {
        return "DATATUNNEL SOURCE('kafka') OPTIONS(servers='"+broker+"',subscribe='incoming',"
            + "format='json',columns=['value string'],startingOffsets='earliest',checkpointLocation='"+checkpoint+"'"
            + extra + ") SINK('kafka') OPTIONS(servers='"+target+"',topic='outgoing',"
            + "'properties.kafka.max.block.ms'='5000')";
    }

    static void stopAfterBatch(String checkpoint) throws Exception {
        var future = pool.submit(() -> spark.sql(sql(checkpoint,broker,"")).collect());
        long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(120);
        while (!future.isDone() && System.nanoTime()<deadline) {
            var active=spark.streams().active();
            if (active.length==1 && active[0].lastProgress()!=null && active[0].lastProgress().numInputRows()==2) {
                active[0].stop();
                future.get(30,TimeUnit.SECONDS);
                System.out.println("normal stop " + checkpoint);
                return;
            }
            Thread.sleep(100);
        }
        future.get(1,TimeUnit.SECONDS);
        throw new AssertionError("missing batch");
    }

    static void expectFailure(String statement, String expected) throws Exception {
        try {
            pool.submit(() -> spark.sql(statement).collect()).get(120,TimeUnit.SECONDS);
            throw new AssertionError("unexpected success");
        } catch (ExecutionException e) {
            Throwable root=e;
            while (root.getCause()!=null) root=root.getCause();
            System.out.println("root="+root);
            if (!root.toString().contains(expected)) throw e;
        }
    }

    static Map<Path,String> snapshot() throws Exception {
        var result=new TreeMap<Path,String>();
        try (var files=Files.walk(Path.of("initial"))) {
            for (var path:(Iterable<Path>)files.filter(Files::isRegularFile)::iterator)
                result.put(path,Base64.getEncoder().encodeToString(Files.readAllBytes(path)));
        }
        return result;
    }

    public static void main(String[] args) throws Exception {
        broker="127.0.0.1:"+args[0];
        var props = new Properties();
        props.put("bootstrap.servers",broker);
        try (var p = new KafkaProducer<String,String>(props,new StringSerializer(),new StringSerializer())) {
            for (var value : List.of("A","B")) p.send(new ProducerRecord<>("incoming","same","{\"value\":\""+value+"\"}")).get();
        }
        spark=SparkSession.builder().master("local[2]").appName("KafkaReplay")
            .config("spark.ui.enabled","false")
            .config("spark.sql.extensions","com.superior.datatunnel.core.DataTunnelExtensions").getOrCreate();
        try {
            stopAfterBatch("initial");
            // Reconstruct the point after sink append but before Spark persisted commit 0.
            for (String item: List.of("metadata","sources/0/0","offsets/0")) {
                Path copy=Path.of("retry",item);
                Files.createDirectories(copy.getParent());
                Files.copy(Path.of("initial",item),copy);
            }
            stopAfterBatch("retry");
            var values=spark.read().format("kafka").option("kafka.bootstrap.servers",broker)
                .option("subscribe","outgoing").load().selectExpr("cast(value as string)").collectAsList();
            System.out.println("replayed="+values);
            if (values.size()!=4) throw new AssertionError(values);
            for (String value: List.of("A","B"))
                if (values.stream().filter(r -> r.getString(0).equals("{\"value\":\""+value+"\"}")).count()!=2)
                    throw new AssertionError(values);
            var before=snapshot();
            expectFailure(sql("initial",broker,",deliveryGuarantee='exactly-once'"),"deliveryGuarantee");
            if (!before.equals(snapshot()) || spark.streams().active().length!=0)
                throw new AssertionError("checkpoint or query changed");
            expectFailure(sql("fault","127.0.0.1:1",""),"TimeoutException");
        } finally {
            for (var q:spark.streams().active()) q.stop();
            pool.shutdownNow();
            spark.stop();
        }
    }
}
