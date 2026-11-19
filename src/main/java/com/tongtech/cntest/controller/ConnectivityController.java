package com.tongtech.cntest.controller;

import com.tongtech.cntest.model.ConnectivityItem;
import com.tongtech.cntest.model.ConnectivityReport;
import com.tongtech.cntest.model.ProbeRequest;
import com.tongtech.cntest.service.ConnectivityService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/**
 * 多协议网络端口一键连通性预检控制器
 */
@Slf4j
@RestController
@RequestMapping("/api/connectivity")
public class ConnectivityController {

    private final ConnectivityService connectivityService;

    @Autowired
    public ConnectivityController(ConnectivityService connectivityService) {
        this.connectivityService = connectivityService;
    }

    /**
     * 一键全量探测所有配置协议的服务端口
     */
    @GetMapping("/check")
    public ResponseEntity<ConnectivityReport> checkAll(
            @RequestParam(value = "timeoutMs", defaultValue = "2000") int timeoutMs) {
        return ResponseEntity.ok(connectivityService.checkAll(timeoutMs));
    }

    /**
     * 自定义单点或单个 URL 快速连通性探测
     */
    @PostMapping("/probe")
    public ResponseEntity<ConnectivityItem> probeSingle(@RequestBody ProbeRequest request) {
        if (request == null) {
            return ResponseEntity.badRequest().build();
        }
        ConnectivityItem item = connectivityService.probeSingle(
                request.getHost(),
                request.getPort(),
                request.getUrl(),
                request.getTimeoutMs()
        );
        return ResponseEntity.ok(item);
    }
}
