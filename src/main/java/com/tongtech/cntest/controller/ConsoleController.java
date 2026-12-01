package com.tongtech.cntest.controller;

import com.tongtech.cntest.config.TlqcnProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 控制台自身元信息（不需鉴权的探活接口）
 */
@RestController
@RequestMapping("/api/console")
public class ConsoleController {

    private final TlqcnProperties tlqcnProperties;

    @Autowired
    public ConsoleController(TlqcnProperties tlqcnProperties) {
        this.tlqcnProperties = tlqcnProperties;
    }

    /**
     * 前端启动时探测：是否需要令牌
     */
    @GetMapping("/ping")
    public ResponseEntity<Map<String, Object>> ping() {
        Map<String, Object> resp = new LinkedHashMap<>();
        boolean authRequired = tlqcnProperties.getConsole() != null
                && tlqcnProperties.getConsole().getToken() != null
                && !tlqcnProperties.getConsole().getToken().isBlank();
        resp.put("authRequired", authRequired);
        resp.put("header", "X-Console-Token");
        return ResponseEntity.ok(resp);
    }
}
