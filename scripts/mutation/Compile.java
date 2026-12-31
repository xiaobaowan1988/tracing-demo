import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import javax.tools.JavaCompiler;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;

/** 在一个 JVM 里依次编译每个目录里的那个源文件，比每次启动 javac 快得多。参数：类路径、放这些目录的目录。 */
public final class Compile {
    public static void main(String[] args) throws Exception {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        boolean ok = true;
        try (StandardJavaFileManager files = compiler.getStandardFileManager(null, null, null);
             Stream<Path> found = Files.walk(Path.of(args[1]))) {
            for (Path source : found.filter(p -> p.toString().endsWith(".java")).sorted().toList()) {
                Path classes = Files.createDirectories(source.resolveSibling("classes"));
                ok &= compiler.getTask(null, files, null, List.of("-g", "-parameters", "-nowarn", "-proc:none", "-cp", args[0],
                    "-d", classes.toString()), null, files.getJavaFileObjects(source)).call();
            }
        }
        System.exit(ok ? 0 : 1);
    }
}
