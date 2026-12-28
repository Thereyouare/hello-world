package plus.fire.frame.modules.web.filter;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import cn.hutool.json.JSONUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import plus.fire.frame.common.constant.FrameConstants;
import plus.fire.frame.common.contract.R;
import plus.fire.frame.config.properties.FrameProperties;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * 控制面指令鉴权：/control/** 必须带 X-Control-Secret，值与配置一致。
 *
 * <p>契约口径是「控制密钥留空 = 拒绝一切下发」，所以密钥未配置时返回 401 而不是放行，
 * 也不能拿空串去比对（否则不带头的请求就等于通过）。未配置只影响下发，不影响任务消费。</p>
 */
@Slf4j
@Component
public class ControlSecretFilter extends OncePerRequestFilter {

    private final FrameProperties properties;

    public ControlSecretFilter(FrameProperties properties) {
        this.properties = properties;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return path == null || !path.startsWith("/control/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String expected = properties.getControl().getSecret();
        if (expected == null || expected.isBlank()) {
            log.warn("拒绝下发：{} {} 节点未配置 frame.control.secret，来源={}",
                    request.getMethod(), request.getRequestURI(), request.getRemoteAddr());
            writeJson(response, HttpServletResponse.SC_UNAUTHORIZED,
                    R.fail(FrameConstants.CODE_UNAUTHORIZED, "节点未配置控制密钥，拒绝一切下发"));
            return;
        }
        String provided = request.getHeader(FrameConstants.HEADER_CONTROL_SECRET);
        if (!matches(expected, provided)) {
            log.warn("拒绝下发：{} {} 密钥不匹配来源={}", request.getMethod(), request.getRequestURI(), request.getRemoteAddr());
            writeJson(response, HttpServletResponse.SC_UNAUTHORIZED,
                    R.fail(FrameConstants.CODE_UNAUTHORIZED, "控制密钥不匹配"));
            return;
        }
        chain.doFilter(request, response);
    }

    private boolean matches(String expected, String provided) {
        if (expected == null || expected.isBlank() || provided == null || provided.isBlank()) {
            return false;
        }
        return MessageDigest.isEqual(expected.getBytes(StandardCharsets.UTF_8), provided.getBytes(StandardCharsets.UTF_8));
    }

    static void writeJson(HttpServletResponse response, int httpStatus, Object body) throws IOException {
        response.setStatus(httpStatus);
        response.setCharacterEncoding("UTF-8");
        response.setContentType("application/json;charset=UTF-8");
        String json = body instanceof String ? (String) body : JSONUtil.toJsonStr(body);
        response.getWriter().write(json);
    }
}
