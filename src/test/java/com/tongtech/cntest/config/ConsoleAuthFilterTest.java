package com.tongtech.cntest.config;

import jakarta.servlet.FilterChain;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ConsoleAuthFilterTest {

    private TlqcnProperties props;
    private ConsoleAuthFilter filter;

    @BeforeEach
    void setUp() {
        props = new TlqcnProperties();
        props.getConsole().setToken("secret-token-123");
        filter = new ConsoleAuthFilter();
        ReflectionTestUtils.setField(filter, "tlqcnProperties", props);
    }

    @Test
    void matrixParamBypassIsBlocked() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/api;x=1/config");
        MockHttpServletResponse res = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilter(req, res, chain);

        assertEquals(401, res.getStatus(), "带矩阵参数的 /api;x=1/config 必须被鉴权拦截");
        verify(chain, never()).doFilter(any(), any());
    }

    @Test
    void contextPathApiRequestIsFiltered() throws Exception {
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/cntest/api/config");
        req.setContextPath("/cntest");
        MockHttpServletResponse res = new MockHttpServletResponse();
        FilterChain chain = mock(FilterChain.class);

        filter.doFilter(req, res, chain);

        assertEquals(401, res.getStatus(), "配置 context-path 后 /cntest/api/config 仍必须鉴权");
        verify(chain, never()).doFilter(any(), any());
    }

    @Test
    void openApiEndpointsAreProtectedWhenTokenEnabled() throws Exception {
        for (String path : new String[] { "/v3/api-docs", "/v3/api-docs/swagger-config", "/swagger-ui/index.html" }) {
            MockHttpServletRequest req = new MockHttpServletRequest("GET", path);
            MockHttpServletResponse res = new MockHttpServletResponse();
            FilterChain chain = mock(FilterChain.class);

            filter.doFilter(req, res, chain);

            assertEquals(401, res.getStatus(), path + " 在启用令牌后必须受鉴权保护");
            verify(chain, never()).doFilter(any(), any());
        }
    }

    @Test
    void pingIsExemptAndValidHeaderPasses() throws Exception {
        MockHttpServletRequest pingReq = new MockHttpServletRequest("GET", "/api/console/ping");
        MockHttpServletResponse pingRes = new MockHttpServletResponse();
        FilterChain pingChain = mock(FilterChain.class);
        filter.doFilter(pingReq, pingRes, pingChain);
        verify(pingChain, times(1)).doFilter(any(), any());

        MockHttpServletRequest authReq = new MockHttpServletRequest("GET", "/api/config");
        authReq.addHeader(ConsoleAuthFilter.HEADER, "secret-token-123");
        MockHttpServletResponse authRes = new MockHttpServletResponse();
        FilterChain authChain = mock(FilterChain.class);
        filter.doFilter(authReq, authRes, authChain);
        assertEquals(200, authRes.getStatus());
        verify(authChain, times(1)).doFilter(any(), any());
    }
}
