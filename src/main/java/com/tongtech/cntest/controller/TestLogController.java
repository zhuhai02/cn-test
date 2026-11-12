package com.tongtech.cntest.controller;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * 实时日志查看控制器
 */
@Slf4j
@RestController
@RequestMapping("/api/logs")
public class TestLogController {

    private static final String LOGS_DIR = "logs";

    /**
     * 读取指定日志文件的末尾 N 行
     */
    @GetMapping("/tail")
    public ResponseEntity<Map<String, Object>> tailLog(
            @RequestParam(value = "type", defaultValue = "function") String type,
            @RequestParam(value = "lines", defaultValue = "100") int lines) {

        String fileName = switch (type.toLowerCase()) {
            case "protocol" -> "protocol_test.log";
            case "perf_producer" -> "perf_producer_test.log";
            case "perf_consumer" -> "perf_consumer_test.log";
            case "application", "app" -> "application.log";
            default -> "function_test.log";
        };

        File file = new File(LOGS_DIR, fileName);
        Map<String, Object> resp = new HashMap<>();
        resp.put("fileName", fileName);

        if (!file.exists() || !file.isFile()) {
            resp.put("lines", Collections.singletonList("[提示] 日志文件暂未生成或为空: " + fileName));
            resp.put("totalLines", 0);
            return ResponseEntity.ok(resp);
        }

        List<String> content = readLastNLines(file, Math.min(lines, 1000));
        resp.put("lines", content);
        resp.put("totalLines", content.size());
        return ResponseEntity.ok(resp);
    }

    /**
     * 下载指定日志文件
     */
    @GetMapping("/download")
    public ResponseEntity<org.springframework.core.io.Resource> downloadLog(
            @RequestParam(value = "type", defaultValue = "function") String type) {

        String fileName = switch (type.toLowerCase()) {
            case "protocol" -> "protocol_test.log";
            case "perf_producer" -> "perf_producer_test.log";
            case "perf_consumer" -> "perf_consumer_test.log";
            case "application", "app" -> "application.log";
            default -> "function_test.log";
        };

        File file = new File(LOGS_DIR, fileName);
        if (!file.exists() || !file.isFile()) {
            return ResponseEntity.notFound().build();
        }

        org.springframework.core.io.Resource resource = new org.springframework.core.io.FileSystemResource(file);
        return ResponseEntity.ok()
                .header(org.springframework.http.HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + fileName + "\"")
                .header(org.springframework.http.HttpHeaders.CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(resource);
    }

    /**
     * 清空指定日志文件
     */
    @PostMapping("/clear")
    public ResponseEntity<Map<String, Object>> clearLog(
            @RequestParam(value = "type", defaultValue = "function") String type) {

        String fileName = switch (type.toLowerCase()) {
            case "protocol" -> "protocol_test.log";
            case "perf_producer" -> "perf_producer_test.log";
            case "perf_consumer" -> "perf_consumer_test.log";
            case "application", "app" -> "application.log";
            default -> "function_test.log";
        };

        File file = new File(LOGS_DIR, fileName);
        if (file.exists() && file.isFile()) {
            try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
                raf.setLength(0);
            } catch (Exception e) {
                return ResponseEntity.internalServerError().body(Collections.singletonMap("message", "清空日志失败: " + e.getMessage()));
            }
        }
        return ResponseEntity.ok(Collections.singletonMap("message", "日志已清空: " + fileName));
    }

    private List<String> readLastNLines(File file, int numLines) {
        List<String> result = new ArrayList<>();
        try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
            long length = raf.length();
            if (length == 0) {
                return result;
            }

            long pos = length - 1;
            int count = 0;
            ByteArrayHelper buffer = new ByteArrayHelper();

            while (pos >= 0 && count < numLines) {
                raf.seek(pos);
                int b = raf.read();
                if (b == '\n') {
                    if (buffer.size() > 0) {
                        result.add(buffer.toReversedString());
                        buffer.reset();
                        count++;
                    }
                } else if (b != '\r') {
                    buffer.append((byte) b);
                }
                pos--;
            }

            if (buffer.size() > 0 && count < numLines) {
                result.add(buffer.toReversedString());
            }

            Collections.reverse(result);
        } catch (Exception e) {
            result.add("[读取异常] " + e.getMessage());
        }
        return result;
    }

    private static class ByteArrayHelper {
        private byte[] buf = new byte[1024];
        private int count = 0;

        void append(byte b) {
            if (count >= buf.length) {
                buf = Arrays.copyOf(buf, buf.length * 2);
            }
            buf[count++] = b;
        }

        int size() {
            return count;
        }

        void reset() {
            count = 0;
        }

        String toReversedString() {
            byte[] rev = new byte[count];
            for (int i = 0; i < count; i++) {
                rev[i] = buf[count - 1 - i];
            }
            String s = new String(rev, StandardCharsets.UTF_8);
            if (s.contains("\uFFFD")) {
                try {
                    String gbk = new String(rev, java.nio.charset.Charset.forName("GBK"));
                    if (!gbk.contains("\uFFFD")) {
                        return gbk;
                    }
                } catch (Exception ignored) {
                }
            }
            return s;
        }
    }
}

