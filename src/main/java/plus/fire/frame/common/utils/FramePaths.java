package plus.fire.frame.common.utils;

import lombok.extern.slf4j.Slf4j;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * 运行期目录：所有落盘位置都以「jar 包所在目录」为基准，不再由配置文件指定。
 *
 * <p>这里不再有 {@code frame.image.root-dir} 与 {@code frame.image.access-base-url}：
 * 部署时把 jar 放在哪个目录，图片就落在该目录下的 {@code frames/}，
 * 订阅清单落在该目录下的 {@code node/}。这样换机器、换目录都不用改配置，
 * 也避免「jar 在 /data/fire_capture、配置文件指向 /other/frames」这种对不上。</p>
 */
@Slf4j
public final class FramePaths {

    /** jar 内嵌类路径的特征串：Spring Boot 从 BOOT-INF/classes 里跑时会出现 */
    private static final String BOOT_CLASSES = "BOOT-INF" + "/classes";

    private FramePaths() {
    }

    /**
     * jar 所在目录；IDE 里跑就是 classes 目录的上一级，取不到则回落到进程工作目录。
     *
     * <p>{@code toURI()} 声明了 {@code URISyntaxException}（显式抛出），按约定就地处理，
     * 取不到就退到工作目录：部署路径解析不该把整个服务卡死。</p>
     *
     * <p>服务器实际拿到的是
     * {@code .../fire-frame-extract.jar/!BOOT-INF/classes} 这种 <b>jar 内</b>路径，
     * 直接拿它当目录用会报 {@code Not a directory}（磁盘采样、图片落盘全挂）。
     * 所以先识别「不是普通磁盘目录」的情况，再退到 jar 文件所在目录。</p>
     */
    public static Path baseDir() {
        try {
            URI uri = FramePaths.class.getProtectionDomain().getCodeSource().getLocation().toURI();
            Path path = resolveDiskPath(uri);
            Path dir = Files.isDirectory(path) ? path : path.getParent();
            if (dir != null) {
                return dir.toAbsolutePath().normalize();
            }
        } catch (URISyntaxException e) {
            log.warn("解析 jar 位置失败（{}），改用进程工作目录", e.getMessage());
        }
        return Paths.get(System.getProperty("user.dir", ".")).toAbsolutePath().normalize();
    }

    /**
     * 把 codeSource 的 URI 转成「磁盘上的真实路径」。
     *
     * <ul>
     *   <li>{@code file:/data/classes/}（IDE 或解压目录）→ 原样；</li>
     *   <li>{@code file:/data/app.jar}（普通 jar）→ 原样，调用方再取 parent 得到 jar 所在目录；</li>
     *   <li>{@code jar:file:/data/app.jar!/BOOT-INF/classes}（jar 内嵌，服务器上实际就是这个形态）→ 退到
     *       {@code /data/app.jar}，调用方再取 parent 得到 {@code /data}。</li>
     * </ul>
     */
    public static Path resolveDiskPath(URI uri) {
        String text = uri.toString();
        int bang = text.indexOf("!/");
        if ("jar".equalsIgnoreCase(uri.getScheme()) || bang >= 0) {
            // 去掉 jar: 前缀与 ! 之后的包内路径，只留 jar 文件本身
            String outer = bang >= 0 ? text.substring(0, bang) : text;
            URI outerUri = URI.create(outer.startsWith("jar:") ? outer.substring("jar:".length()) : outer);
            return Paths.get(outerUri);
        }
        Path path = Paths.get(uri);
        // 兜底：file URI 里也可能直接带 !BOOT-INF/classes（没有 jar: 前缀）
        String plain = path.toString();
        int marker = plain.indexOf("!");
        if (marker >= 0) {
            String head = plain.substring(0, marker);
            if (head.endsWith(".jar")) {
                return Paths.get(head);
            }
            Path up = Paths.get(head);
            while (up != null && up.getFileName() != null
                    && (up.getFileName().toString().startsWith("!") || BOOT_CLASSES.endsWith(up.getFileName().toString()))) {
                up = up.getParent();
            }
            return up != null ? up : path;
        }
        return path;
    }

    /** @return 图片根目录：{base}/frames，落盘与 H6 读图共用同一基准 */
    public static Path imageRoot() {
        return baseDir().resolve("frames");
    }

    /** @return 订阅清单目录：{base}/node，topics.json 落盘位置 */
    public static Path nodeDir() {
        return baseDir().resolve("node");
    }
}
