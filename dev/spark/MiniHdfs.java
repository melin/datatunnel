import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.MiniDFSCluster;

public class MiniHdfs {
    public static void main(String[] args) throws Exception {
        var conf = new HdfsConfiguration();
        conf.set(MiniDFSCluster.HDFS_MINIDFS_BASEDIR, Path.of("dfs").toAbsolutePath().toString());
        conf.set("dfs.namenode.http-address","127.0.0.1:0");
        conf.set("dfs.datanode.http.address","127.0.0.1:0");
        MiniDFSCluster cluster = new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
        try {
            cluster.waitActive();
            Files.writeString(Path.of("uri"),cluster.getURI().toString());
            for (int i=0;i<1800 && !Files.exists(Path.of("stop"));i++) Thread.sleep(1000);
        } finally { cluster.shutdown(); }
    }
}
