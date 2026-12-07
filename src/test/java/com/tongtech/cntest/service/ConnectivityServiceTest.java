package com.tongtech.cntest.service;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.ConnectivityItem;
import com.tongtech.cntest.model.ConnectivityReport;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class ConnectivityServiceTest {

    @Test
    public void testParseHostPort() {
        // Test standard protocol urls
        ConnectivityService.HostPort hp1 = ConnectivityService.parseHostPort("tlqcn://10.10.22.133:27294", 27294);
        assertNotNull(hp1);
        assertEquals("10.10.22.133", hp1.host);
        assertEquals(27294, hp1.port);

        // Test http url with path
        ConnectivityService.HostPort hp2 = ConnectivityService.parseHostPort("http://10.10.22.162:8080/admin", 80);
        assertNotNull(hp2);
        assertEquals("10.10.22.162", hp2.host);
        assertEquals(8080, hp2.port);

        // Test raw host:port
        ConnectivityService.HostPort hp3 = ConnectivityService.parseHostPort("10.10.22.133:9876", 9876);
        assertNotNull(hp3);
        assertEquals("10.10.22.133", hp3.host);
        assertEquals(9876, hp3.port);

        // Test scheme without port (default port fallback)
        ConnectivityService.HostPort hp4 = ConnectivityService.parseHostPort("amqp://localhost", 5672);
        assertNotNull(hp4);
        assertEquals("localhost", hp4.host);
        assertEquals(5672, hp4.port);
    }

    @Test
    public void testCheckAllEmptyConfig() {
        TlqcnProperties props = new TlqcnProperties();
        ConnectivityService service = new ConnectivityService(props);
        ConnectivityReport report = service.checkAll(500);
        assertNotNull(report);
        assertEquals(0, report.getTotal());
        assertNotNull(report.getCheckTime());
    }

    @Test
    public void testProbeSingleInvalidHost() {
        TlqcnProperties props = new TlqcnProperties();
        ConnectivityService service = new ConnectivityService(props);
        // Test empty host
        ConnectivityItem itemEmpty = service.probeSingle("", 0, null, 300);
        assertNotNull(itemEmpty);
        assertFalse(itemEmpty.isReachable());
        assertNotNull(itemEmpty.getError());

        // Test closed local port
        ConnectivityItem itemClosed = service.probeSingle("127.0.0.1", 59999, null, 300);
        assertNotNull(itemClosed);
        assertFalse(itemClosed.isReachable());
        assertNotNull(itemClosed.getError());
    }

    @Test
    public void testSchemePortInferenceUserInfoAndPortRange() {
        ConnectivityService.HostPort httpsHp = ConnectivityService.parseHostPort("https://broker.example.com/admin", 8080);
        assertNotNull(httpsHp);
        assertEquals("broker.example.com", httpsHp.host);
        assertEquals(443, httpsHp.port);

        ConnectivityService.HostPort tlqHp = ConnectivityService.parseHostPort("tlqcn://10.0.0.1", 0);
        assertNotNull(tlqHp);
        assertEquals(27294, tlqHp.port);

        ConnectivityService.HostPort userInfoHp = ConnectivityService.parseHostPort("amqp://user:pass@10.0.0.2:5672/vhost1", 0);
        assertNotNull(userInfoHp);
        assertEquals("10.0.0.2", userInfoHp.host);
        assertEquals(5672, userInfoHp.port);

        // 非法端口 (>65535) 不得返回越界端口
        assertNull(ConnectivityService.parseHostPort("10.0.0.3:99999", 0));
    }
}
