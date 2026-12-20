import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.jar.*;
import java.util.regex.Pattern;

/** Run on the build JDK, selecting the target view of multi-release jars. */
public class CheckClasspath {
    static final Pattern SCALA = Pattern.compile("_(2\\.\\d+)(?=[-.])|^scala-(?:library|reflect|compiler)-(2\\.\\d+)\\.");
    public static void main(String[] args) throws Exception {
        boolean legacy = args[0].equals("3.5");
        if (!legacy && !args[0].equals("4.1")) throw new IllegalArgumentException(args[0]);
        int java = legacy ? 11 : 17;
        String scala = legacy ? "2.12" : "2.13";
        Set<String> problems = new TreeSet<>();
        int count = 0;
        for (String entry : args[1].split(File.pathSeparator)) {
            Path path = Path.of(entry);
            String name = path.getFileName().toString();
            var suffix = SCALA.matcher(name);
            if (suffix.find() && !scala.equals(suffix.group(1)) && !scala.equals(suffix.group(2)))
                problems.add(name + " expected Scala " + scala);
            boolean portable = name.matches("datatunnel-sdk-[0-9]+\\.[0-9]+\\.[0-9]+(-SNAPSHOT)?\\.jar");
            if (!portable && name.startsWith("datatunnel-") && !name.endsWith("-spark-"+args[0]+"_"+scala+".jar"))
                problems.add(name + " wrong DataTunnel profile");
            if (name.matches("spark-.*_2\\.\\d+-[34]\\..*") && !name.contains("_"+scala+"-"+args[0]+"."))
                problems.add(name + " wrong Spark version");
            try (JarFile jar = new JarFile(path.toFile(), false, JarFile.OPEN_READ, Runtime.Version.parse(""+java))) {
                var files = jar.versionedStream().iterator();
                while (files.hasNext()) {
                    var file = files.next();
                    if (!file.getName().endsWith(".class") || file.getName().startsWith("META-INF/versions/")) continue;
                    try (var input = new DataInputStream(jar.getInputStream(file))) {
                        if (input.readInt()!=0xcafebabe) throw new IOException(file.getName());
                        input.readUnsignedShort();
                        int major = input.readUnsignedShort();
                        if (major > 44+java) {
                            problems.add(name + " " + file.getName() + " major=" + major);
                            break;
                        }
                        count++;
                    }
                }
            }
        }
        if (count==0) throw new IllegalStateException("empty classpath");
        if (!problems.isEmpty()) throw new IllegalStateException(String.join("\n",problems));
        System.out.println("Spark "+args[0]+", Scala "+scala+", Java "+java+", classes="+count);
    }
}
