package plus.fire.frame.modules.image.storage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import plus.fire.frame.modules.image.storage.LocalImageStore;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 本地图片仓库：按 年/月/日/设备/任务_帧号.jpg 落盘，路径必须锁在 root-dir 内。
 */
class LocalImageStoreTest {

    private Path tempRoot;
    private LocalImageStore store;

    @BeforeEach
    void setUp() throws IOException {
        tempRoot = Files.createTempDirectory("frame-store-test");
        store = new LocalImageStore(tempRoot);
        store.init();
    }

    @AfterEach
    void tearDown() throws IOException {
        if (tempRoot != null && Files.exists(tempRoot)) {
            try (var paths = Files.walk(tempRoot)) {
                paths.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException ignored) {
                        // 清理失败不影响用例结论
                    }
                });
            }
        }
    }

    @Test
    void 保存后能读回同样的字节() throws IOException {
        String relative = "2026/11/25/DEV001/FT001_1.jpg";
        byte[] bytes = new byte[]{1, 2, 3, 4, 5};

        String saved = store.save(relative, bytes);

        assertThat(saved).isEqualTo(relative);
        assertThat(store.read(relative)).isEqualTo(bytes);
        assertThat(store.exists(relative)).isTrue();
        assertThat(Files.exists(tempRoot.resolve(relative))).isTrue();
    }

    @Test
    void 保存时自动建目录() throws IOException {
        store.save("2026/12/31/DEV009/FT009_1.jpg", new byte[]{9});

        assertThat(Files.isDirectory(tempRoot.resolve("2026/12/31/DEV009"))).isTrue();
    }

    @Test
    void 上级目录逃逸被拒绝() {
        assertThat(store.resolve("../../etc/passwd")).isNull();
        assertThat(store.resolve("2026/../../../outside.jpg")).isNull();
    }

    @Test
    void 绝对路径被拒绝() {
        assertThat(store.resolve("C:/Windows/win.ini")).isNull();
        assertThat(store.resolve("/etc/shadow")).isNull();
    }

    @Test
    void 空路径被拒绝() {
        assertThat(store.resolve(null)).isNull();
        assertThat(store.resolve("  ")).isNull();
    }

    @Test
    void 正常路径解析到根目录之下() {
        Path resolved = store.resolve("2026/11/25/DEV001/FT001_1.jpg");

        assertThat(resolved).isNotNull();
        assertThat(resolved.startsWith(tempRoot.toAbsolutePath().normalize())).isTrue();
    }

    @Test
    void 读取不存在的图片返回空() throws IOException {
        assertThat(store.read("2026/11/25/DEV404/none.jpg")).isNull();
        assertThat(store.exists("2026/11/25/DEV404/none.jpg")).isFalse();
    }

    @Test
    void 删除后不再存在() throws IOException {
        String relative = "2026/11/25/DEV002/FT002_1.jpg";
        store.save(relative, new byte[]{7, 7});

        assertThat(store.delete(relative)).isTrue();
        assertThat(store.exists(relative)).isFalse();
    }

    @Test
    void 越界路径不能读也不能写() throws IOException {
        assertThatThrownBy(() -> store.save("../escape.jpg", new byte[]{1})).isInstanceOf(IOException.class);
        assertThat(store.read("../escape.jpg")).isNull();
    }

    @Test
    void 根目录会按配置自动创建() {
        assertThat(Files.isDirectory(tempRoot)).isTrue();
        assertThat(store.rootPath()).isEqualTo(tempRoot.toAbsolutePath().normalize());
    }
}
