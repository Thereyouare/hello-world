package plus.fire.frame.modules.image.storage;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import plus.fire.frame.common.utils.FramePaths;

/**
 * 本地磁盘图片存储。
 *
 * <p>落盘规则：{jar 所在目录}/frames/{yyyy}/{MM}/{dd}/{deviceCode}/{taskNo}_{frameNo}.jpg，
 * 库里只存相对路径，节点之间不互相引用本地文件。根目录不再读配置，
 * H4 下发目录也失效——换目录唯一办法是把 jar 放到别的目录。</p>
 */
@Slf4j
@Component
public class LocalImageStore implements IImageStore {

    private final Path root;

    public LocalImageStore() {
        this(FramePaths.imageRoot());
    }

    /** 包内可见：单测直接指定根目录，不依赖 jar 位置 */
    public LocalImageStore(Path root) {
        this.root = root.toAbsolutePath().normalize();
    }

    @PostConstruct
    public void init() throws IOException {
        Path root = rootPath();
        Files.createDirectories(root);
        if (!Files.isWritable(root)) {
            throw new IllegalStateException("图片根目录不可写：" + root);
        }
        log.info("图片根目录就绪: {}", root);
    }

    /** 当前根目录 */
    public Path rootPath() {
        return root;
    }

    @Override
    public String save(String relativePath, byte[] bytes) throws IOException {
        Path target = resolve(relativePath);
        if (target == null) {
            throw new IOException("非法图片路径：" + relativePath);
        }
        Files.createDirectories(target.getParent());
        // 先写临时文件再原子改名，避免读取方读到半张图
        Path tmp = target.resolveSibling(target.getFileName() + ".part");
        Files.write(tmp, bytes);
        Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        return relativePath;
    }

    @Override
    public byte[] read(String relativePath) throws IOException {
        Path path = resolve(relativePath);
        if (path == null || !Files.isRegularFile(path)) {
            return null;
        }
        return Files.readAllBytes(path);
    }

    @Override
    public boolean delete(String relativePath) throws IOException {
        Path path = resolve(relativePath);
        return path != null && Files.deleteIfExists(path);
    }

    @Override
    public boolean exists(String relativePath) {
        Path path = resolve(relativePath);
        return path != null && Files.isRegularFile(path);
    }

    @Override
    public Path resolve(String relativePath) {
        if (relativePath == null || relativePath.isBlank()) {
            return null;
        }
        String cleaned = relativePath.replace('\\', '/').trim();
        // 绝对路径（含 Windows 盘符）一律不接受，避免 root.resolve 把根目录整个顶掉
        if (cleaned.startsWith("/") || cleaned.matches("^[A-Za-z]:.*")) {
            return null;
        }
        while (cleaned.startsWith("/")) {
            cleaned = cleaned.substring(1);
        }
        if (cleaned.contains("..") || cleaned.contains("\u0000")) {
            return null;
        }
        Path root = rootPath();
        Path target = root.resolve(cleaned).normalize();
        if (!target.startsWith(root) || target.equals(root)) {
            return null;
        }
        return target;
    }

    /** 仅供调试：把相对路径按根目录展开成绝对路径 */
    public Path absolute(String relativePath) {
        Path path = resolve(relativePath);
        return path == null ? null : path.toAbsolutePath().normalize();
    }

    static Path toPath(String dir) {
        return Paths.get(dir).toAbsolutePath().normalize();
    }
}