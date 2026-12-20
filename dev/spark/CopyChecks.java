import com.superior.datatunnel.api.DistCpContext;
import com.superior.datatunnel.api.model.DistCpOption;
import com.superior.datatunnel.distcp.HdfsDistCpAction;
import com.superior.datatunnel.distcp.objects.SerializableFileStatus;
import com.superior.datatunnel.distcp.utils.CopyUtils;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.spark.sql.SparkSession;

public class CopyChecks {
    public static void main(String[] args) throws Exception {
        try (var spark = SparkSession.builder().appName("copy").master("local[2]")
                .config("spark.ui.enabled","false").getOrCreate()) {
            var source = Files.createDirectory(Path.of("orders"));
            var target = Files.createDirectory(Path.of("archive"));
            var bytes = new byte[1024*1024];
            new java.util.Random(123).nextBytes(bytes);
            var input = Files.write(source.resolve("include.bin"), bytes);
            Files.writeString(source.resolve("exclude.tmp"),"skip");
            Files.writeString(target.resolve("keep.txt"),"keep");
            var opt = new DistCpOption();
            opt.setSrcPaths(new String[]{source.toUri().toString()});
            opt.setDestPath(target.toUri().toString());
            opt.setExcludes(new String[]{".*tmp$"});
            opt.setBandwidthLimitBytesPerSec(524288L);
            opt.setDelete(false);
            var ctx = new DistCpContext();
            ctx.setOption(opt);
            long start=System.nanoTime();
            new HdfsDistCpAction().run(ctx);
            long elapsed=(System.nanoTime()-start)/1000000;
            try (var files=Files.walk(target)) {
                var list=files.filter(Files::isRegularFile).filter(p->!p.getFileName().toString().startsWith("."))
                        .sorted().toArray(Path[]::new);
                if (list.length!=2 || !Files.readString(target.resolve("keep.txt")).equals("keep")
                        || !list[1].endsWith("include.bin") || !Arrays.equals(bytes,Files.readAllBytes(list[1]))
                        || elapsed<1500) throw new AssertionError(Arrays.toString(list)+" ms="+elapsed);
            }
            var fs = org.apache.hadoop.fs.FileSystem.getLocal(spark.sparkContext().hadoopConfiguration());
            var status = SerializableFileStatus.apply(fs.getFileStatus(new org.apache.hadoop.fs.Path(input.toUri())));
            var dest=target.resolve("interrupted.bin");
            var failure = new AtomicReference<Throwable>();
            CopyUtils.setGlobalBandwidth(32768L);
            var thread = new Thread(()->{
                try {
                    CopyUtils.performCopy(fs,status,fs,dest.toUri(),false,false,12345L,opt);
                } catch (Throwable t) {failure.set(t);}
            });
            thread.start();
            try {
                // Interrupt during the actual throttled transfer, after Hadoop's file creation subprocess.
                long deadline=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
                while (Arrays.stream(thread.getStackTrace()).noneMatch(frame ->
                        frame.getClassName().contains("BandwidthLimiter") && frame.getMethodName().equals("acquire"))) {
                    if (!thread.isAlive() || System.nanoTime()>deadline) throw new AssertionError("transfer never started");
                    Thread.sleep(10);
                }
                thread.interrupt();
                thread.join(3000);
                if (thread.isAlive() || Files.exists(dest) || failure.get()==null
                        || !failure.get().toString().contains("interrupted.bin")) throw new AssertionError(failure.get());
            } finally {
                CopyUtils.setGlobalBandwidth(104857600L);
                thread.join(5000);
                CopyUtils.setGlobalBandwidth(0L);
            }
            System.out.println("PASS bytes=1048576 elapsedMs="+elapsed+" incomplete=interrupted.bin");
        }
    }
}
