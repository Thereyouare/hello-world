package plus.fire.frame.common.utils;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.nio.file.Paths;

import static org.assertj.core.api.Assertions.assertThat;
import plus.fire.frame.common.utils.FramePaths;

/**
 * 服务器上 codeSource 拿到的是 jar 内嵌路径（{@code .../app.jar/!BOOT-INF/classes}），
 * 不能直接当目录用，这里固化「退到 jar 所在目录」的解析规则。
 *
 * <p>断言一律用 {@link Path#endsWith(Path)}，不写死绝对路径：Linux 上 {@code /data/x}
 * 到 Windows 会变成 {@code D:\data\x}，按完整路径断言必然假失败。</p>
 */
class FramePathsTest {

    @Test
    void 普通目录原样返回() {
        Path path = FramePaths.resolveDiskPath(Paths.get("/opt/app/classes").toUri());

        assertThat(path.endsWith(Paths.get("opt", "app", "classes"))).isTrue();
    }

    @Test
    void jar文件本身原样返回() {
        Path jar = Paths.get("/data/fire_capture/fire-frame-extract.jar");
        Path path = FramePaths.resolveDiskPath(jar.toUri());

        assertThat(path.getFileName().toString()).isEqualTo("fire-frame-extract.jar");
        assertThat(path.endsWith(Paths.get("fire_capture", "fire-frame-extract.jar"))).isTrue();
    }

    @Test
    void jar内嵌类路径退到jar文件() {
        Path jar = Paths.get("/data/fire_capture/fire-frame-extract.jar");
        Path path = FramePaths.resolveDiskPath(java.net.URI.create("jar:" + jar.toUri() + "!/BOOT-INF/classes"));

        assertThat(path.getFileName().toString()).isEqualTo("fire-frame-extract.jar");
        assertThat(path.getParent().getFileName().toString()).isEqualTo("fire_capture");
    }

    @Test
    void 没有jar前缀的包内路径也能退到jar文件() {
        Path jar = Paths.get("/data/fire_capture/fire-frame-extract.jar");
        Path path = FramePaths.resolveDiskPath(java.net.URI.create(jar.toUri() + "/!BOOT-INF/classes"));

        assertThat(path.getFileName().toString()).isEqualTo("fire-frame-extract.jar");
    }

    @Test
    void 图片根目录是基准目录下面的frames() {
        assertThat(FramePaths.imageRoot()).isEqualTo(FramePaths.baseDir().resolve("frames"));
        assertThat(FramePaths.nodeDir()).isEqualTo(FramePaths.baseDir().resolve("node"));
    }

    @Test
    void 从jar内路径解析出的基准目录是jar所在目录() {
        Path jar = Paths.get("/data/fire_capture/fire-frame-extract.jar");
        Path resolved = FramePaths.resolveDiskPath(java.net.URI.create("jar:" + jar.toUri() + "!/BOOT-INF/classes"));

        assertThat(resolved.getParent().getFileName().toString()).isEqualTo("fire_capture");
    }
}
