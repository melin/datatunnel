import com.superior.datatunnel.api.ConnectorProvider;
import com.superior.datatunnel.api.DataTunnelContext;
import com.superior.datatunnel.common.util.ConnectorRegistry;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.jar.JarFile;
import org.apache.spark.sql.SparkSession;

/** Certifies the offline sample contract. Run in a fresh JVM with the installed plugin on the classpath. */
public final class SourceTck {
    static ConnectorRegistry verify(Path jar, String id, String direction) throws Exception {
        try (var archive = new JarFile(jar.toFile())) {
            if (archive.getEntry("META-INF/services/"+ConnectorProvider.class.getName())==null)
                throw new IllegalArgumentException("Missing connector descriptor in "+jar);
            if (archive.stream().anyMatch(e -> e.getName().startsWith("org/apache/spark/")
                    || e.getName().startsWith("com/superior/datatunnel/api/") || e.getName().startsWith("scala/")))
                throw new IllegalArgumentException("Shared API bundled in "+jar);
        }
        try {
            var registry = new ConnectorRegistry(org.apache.spark.package$.MODULE$.SPARK_VERSION(),
                    scala.util.Properties.versionNumberString(), ServiceLoader.load(ConnectorProvider.class));
            var provider = direction.equals("READ") ? registry.source(id) : registry.sink(id);
            if (!registry.capabilities(id).contains(direction) || !(provider instanceof ConnectorProvider))
                throw new IllegalArgumentException("Unsupported direction " + direction + " for " + id);
            if (!Path.of(provider.getClass().getProtectionDomain().getCodeSource().getLocation().toURI())
                    .toRealPath().equals(jar.toRealPath())) throw new IllegalArgumentException("Wrong provider origin");
            return registry;
        } catch (LinkageError | ServiceConfigurationError error) {
            throw new IllegalArgumentException("Cannot load connector or dependency from " + jar,error);
        }
    }

    public static void main(String[] args) throws Exception {
        var file=Path.of(args[0]);
        String name=args[1];
        var registry=verify(file,name,"READ");
        try {
            verify(file,name,"WRITE");
            throw new AssertionError("source certified as sink");
        } catch (IllegalArgumentException expected) {
            if (!expected.getMessage().contains("Unsupported direction WRITE")) throw expected;
        }
        try (var spark=SparkSession.builder().master("local[2]").appName("source-tck")
                .config("spark.ui.enabled","false").getOrCreate()) {
            var source = registry.source(name);
            var contract = ((ConnectorProvider)source).options("Source");
            contract.validate(Map.of("columns", List.of("*")));
            var context = new DataTunnelContext();
            context.setSparkSession(spark);
            context.setSourceOption(source.getOptionClass().getConstructor().newInstance());
            var result=source.read(context).orderBy("id").collectAsList();
            if (result.size()!=2 || result.get(0).getLong(0)!=41 || result.get(1).getLong(0)!=42)
                throw new AssertionError(result);
            System.out.println("TCK source="+name+" rows=41,42 WRITE=rejected");
        }
    }
}
