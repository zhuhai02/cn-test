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
}
