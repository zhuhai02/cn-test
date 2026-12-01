package com.tongtech.cntest.config;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * 控制台 API 访问令牌校验。
 * <p>
 * tlqcn.console.token 为空时不鉴权；配置后，除 /api/console/ping 与静态页面外，
 * 所有 /api/** 请求必须携带请求头 X-Console-Token（或 query 参数 token）且与配置一致，否则返回 401。
 * </p>
 */
@Slf4j
@Component
@Order(1)
public class ConsoleAuthFilter extends OncePerRequestFilter {

    public static final String HEADER = "X-Console-Token";
    private static final String PING_PATH = "/api/console/ping";

    @Autowired
    private TlqcnProperties tlqcnProperties;

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return path == null || !path.startsWith("/api/") || PING_PATH.equals(path);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String expected = tlqcnProperties.getConsole() != null ? tlqcnProperties.getConsole().getToken() : null;
        if (expected == null || expected.isBlank()) {
            chain.doFilter(request, response);
            return;
        }
        String provided = request.getHeader(HEADER);
        if (provided == null || provided.isBlank()) {
            provided = request.getParameter("token");
        }
        if (provided != null && constantTimeEquals(expected.trim(), provided.trim())) {
            chain.doFilter(request, response);
            return;
        }
        if (log.isWarnEnabled()) {
            log.warn("[控制台鉴权] 拒绝未授权访问: {} {} from {}", request.getMethod(), request.getRequestURI(),
                    request.getRemoteAddr());
        }
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType("application/json;charset=UTF-8");
        response.getWriter().write("{\"message\":\"控制台需要访问令牌：请在请求头携带 " + HEADER + "\"}");
    }

    private static boolean constantTimeEquals(String a, String b) {
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }
}
