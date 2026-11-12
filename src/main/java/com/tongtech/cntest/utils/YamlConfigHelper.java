package com.tongtech.cntest.utils;

import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 保持格式与注释的 YAML 属性更新工具
 */
@Slf4j
public class YamlConfigHelper {

    private static final Pattern SECTION_PATTERN = Pattern.compile("^(\\s*)([A-Za-z0-9_-]+):\\s*(?:#.*)?$");
    private static final Pattern KV_PATTERN = Pattern.compile("^(\\s*)([A-Za-z0-9_-]+):\\s*(.*?)\\s*(#.*)?$");

    private static class StackEntry {
        int indent;
        String key;

        StackEntry(int indent, String key) {
            this.indent = indent;
            this.key = key;
        }
    }

    /**
     * 更新指定文件中的 YAML 属性值
     */
    public static boolean updateYamlFile(File yamlFile, Map<String, String> updates) {
        if (yamlFile == null || !yamlFile.exists() || !yamlFile.isFile()) {
            return false;
        }

        try {
            List<String> lines = Files.readAllLines(yamlFile.toPath(), StandardCharsets.UTF_8);
            List<String> newLines = updateYamlLines(lines, updates);
            Files.write(yamlFile.toPath(), newLines, StandardCharsets.UTF_8);
            log.info("成功持久化更新配置文件: {}", yamlFile.getAbsolutePath());
            return true;
        } catch (IOException e) {
            log.error("更新 YAML 文件失败: {} - {}", yamlFile.getAbsolutePath(), e.getMessage());
            return false;
        }
    }

    /**
     * 对行列表应用属性替换
     */
    public static List<String> updateYamlLines(List<String> lines, Map<String, String> updates) {
        if (updates == null || updates.isEmpty()) {
            return new ArrayList<>(lines);
        }

        // 转为小写路径映射方便不区分大小写匹配
        Map<String, String> lowerCaseUpdates = new HashMap<>();
        for (Map.Entry<String, String> entry : updates.entrySet()) {
            if (entry.getKey() != null && entry.getValue() != null) {
                lowerCaseUpdates.put(entry.getKey().toLowerCase(), entry.getValue());
            }
        }

        List<String> result = new ArrayList<>(lines.size());
        List<StackEntry> sectionStack = new ArrayList<>();

        for (String line : lines) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                result.add(line);
                continue;
            }

            int indent = getLeadingSpaces(line);

            // 弹出缩进更深或相等的旧层级
            while (!sectionStack.isEmpty() && sectionStack.get(sectionStack.size() - 1).indent >= indent) {
                sectionStack.remove(sectionStack.size() - 1);
            }

            Matcher secMatcher = SECTION_PATTERN.matcher(line);
            if (secMatcher.matches()) {
                String sectionKey = secMatcher.group(2).toLowerCase();
                sectionStack.add(new StackEntry(indent, sectionKey));
                result.add(line);
                continue;
            }

            Matcher kvMatcher = KV_PATTERN.matcher(line);
            if (kvMatcher.matches()) {
                String leadingSpaces = kvMatcher.group(1);
                String key = kvMatcher.group(2);
                String oldVal = kvMatcher.group(3);
                String comment = kvMatcher.group(4);

                String fullPath = buildCurrentPath(sectionStack, key.toLowerCase());
                if (lowerCaseUpdates.containsKey(fullPath)) {
                    String newVal = lowerCaseUpdates.get(fullPath);
                    String commentPart = (comment != null && !comment.isBlank()) ? " " + comment : "";

                    // 保持原有值的包裹样式（如果原值有双引号，新值也保持双引号）
                    String formattedVal = formatYamlValue(newVal, oldVal);
                    String newLine = leadingSpaces + key + ": " + formattedVal + commentPart;
                    result.add(newLine);
                    continue;
                }
            }

            result.add(line);
        }

        return result;
    }

    private static String buildCurrentPath(List<StackEntry> stack, String currentKey) {
        StringBuilder sb = new StringBuilder();
        for (StackEntry entry : stack) {
            if (sb.length() > 0) {
                sb.append(".");
            }
            sb.append(entry.key);
        }
        if (sb.length() > 0) {
            sb.append(".");
        }
        sb.append(currentKey);
        return sb.toString();
    }

    private static int getLeadingSpaces(String line) {
        int count = 0;
        for (int i = 0; i < line.length(); i++) {
            if (line.charAt(i) == ' ') {
                count++;
            } else if (line.charAt(i) == '\t') {
                count += 4;
            } else {
                break;
            }
        }
        return count;
    }

    private static String formatYamlValue(String newVal, String oldVal) {
        if (newVal == null) {
            return "";
        }
        if (oldVal != null && oldVal.startsWith("\"") && oldVal.endsWith("\"") && oldVal.length() >= 2) {
            return "\"" + newVal.replace("\"", "\\\"") + "\"";
        }
        return newVal;
    }
}

