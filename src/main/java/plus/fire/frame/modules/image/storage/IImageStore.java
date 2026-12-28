package plus.fire.frame.modules.image.storage;

import java.io.IOException;
import java.nio.file.Path;

/**
 * 图片存储抽象。当前只有本地实现，切对象存储时只换实现类。
 */
public interface IImageStore {

    /**
     * 保存图片。
     *
     * @param relativePath 相对路径，形如 2026/11/25/DEV001/FT20261125000001_1.jpg
     * @param bytes        JPEG 字节
     * @return 写入的相对路径
     */
    String save(String relativePath, byte[] bytes) throws IOException;

    /** 读取图片字节，文件不存在返回 null */
    byte[] read(String relativePath) throws IOException;

    boolean delete(String relativePath) throws IOException;

    boolean exists(String relativePath);

    /** 把相对路径解析成真实绝对路径，越界或非法返回 null */
    Path resolve(String relativePath);
}
