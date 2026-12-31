import java.io.IOException;
import java.lang.instrument.ClassDefinition;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.List;

/**
 * 在运行中的 JVM 里替换类，供 verify-rules.py 临时改坏业务代码。只用于测试环境。
 *
 * <p>参数是一个目录：{@code classes/} 里是要用的类；出现 {@code request} 文件时替换已经加载的，结果写到 {@code result}。
 * 还没有加载的类在加载时替换，所以重启也有效。
 */
public final class SwapAgent {
    public static void premain(String directory, Instrumentation instrumentation) {
        Path root = Path.of(directory);
        instrumentation.addTransformer(new ClassFileTransformer() {
            @Override
            public byte[] transform(ClassLoader loader, String name, Class<?> redefined, ProtectionDomain domain, byte[] bytes) {
                Path file = root.resolve("classes").resolve(name == null ? "?" : name.replace('/', '.') + ".class");
                try {
                    return redefined == null && Files.exists(file) ? Files.readAllBytes(file) : null;
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }
        });
        Thread.ofPlatform().daemon().name("swap").start(() -> {
            while (true) {
                try {
                    Thread.sleep(50);
                    if (Files.deleteIfExists(root.resolve("request"))) {
                        Files.writeString(root.resolve("result.tmp"), swap(root, instrumentation));
                        Files.move(root.resolve("result.tmp"), root.resolve("result"));
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
        });
    }

    private static String swap(Path root, Instrumentation instrumentation) throws IOException {
        List<ClassDefinition> definitions = new ArrayList<>();
        for (Class<?> type : instrumentation.getAllLoadedClasses()) {
            Path file = root.resolve("classes").resolve(type.getName().replace('/', '.') + ".class");
            if (type.getName().startsWith("com.example.apm.") && Files.exists(file)) {
                definitions.add(new ClassDefinition(type, Files.readAllBytes(file)));
            }
        }
        try {
            instrumentation.redefineClasses(definitions.toArray(ClassDefinition[]::new));
            return "ok " + definitions.size();
        } catch (Throwable e) {
            return "failed " + e;
        }
    }
}
