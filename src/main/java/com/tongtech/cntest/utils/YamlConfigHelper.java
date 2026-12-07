package com.tongtech.cntest.utils;

import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 保持格式与注释的 YAML 属性更新工具（线程安全、防换行注入、支持引号内 # 与注释键激活）
 */
@Slf4j
public class YamlConfigHelper {

    private static final Pattern SECTION_PATTERN = Pattern.compile("^(\\s*)([A-Za-z0-9_-]+):\\s*(?:#.*)?$");
    private static final Pattern KV_PREFIX_PATTERN = Pattern.compile("^(\\s*)([A-Za-z0-9_-]+):\\s*(.*)$");
    private static final Pattern COMMENTED_KV_PATTERN = Pattern.compile("^(\\s*)#\\s*([A-Za-z0-9_-]+):\\s*(.*)$");
    private static final Object FILE_LOCK = new Object();

    private static class StackEntry {
        int indent;
        String key;

        StackEntry(int indent, String key) {
            this.indent = indent;
            this.key = key;
        }
    }

    /**
     * 更新指定文件中的 YAML 属性值（同步原子替换，避免并发写入损坏文件）
     */
    public static boolean updateYamlFile(File yamlFile, Map<String, String> updates) {
        if (yamlFile == null || !yamlFile.exists() || !yamlFile.isFile()) {
            return false;
        }

        synchronized (FILE_LOCK) {
            Path target = yamlFile.toPath();
            Path tmp = null;
            try {
                List<String> lines = Files.readAllLines(target, StandardCharsets.UTF_8);
                List<String> newLines = updateYamlLines(lines, updates);
                Path parent = target.toAbsolutePath().getParent();
                tmp = Files.createTempFile(parent, target.getFileName().toString() + ".", ".tmp");
                Files.write(tmp, newLines, StandardCharsets.UTF_8);
                try {
                    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                } catch (IOException atomicEx) {
                    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
                }
                tmp = null;
                log.info("成功持久化更新配置文件: {}", yamlFile.getAbsolutePath());
                return true;
            } catch (IOException e) {
                log.error("更新 YAML 文件失败: {} - {}", yamlFile.getAbsolutePath(), e.getMessage());
                return false;
            } finally {
                if (tmp != null) {
                    try {
                        Files.deleteIfExists(tmp);
                    } catch (IOException ignored) {
                    }
                }
            }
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
            if (trimmed.isEmpty()) {
                result.add(line);
                continue;
            }

            // 支持取消注释并更新被注释掉的配置项（如 # s2c-rt-threshold-ms: 15.0）
            if (trimmed.startsWith("#")) {
                Matcher commentedMatcher = COMMENTED_KV_PATTERN.matcher(line);
                if (commentedMatcher.matches()) {
                    String leadingSpaces = commentedMatcher.group(1);
                    String key = commentedMatcher.group(2);
                    int indent = getLeadingSpaces(line);
                    List<StackEntry> effectiveStack = new ArrayList<>();
                    for (StackEntry e : sectionStack) {
                        if (e.indent < indent) {
                            effectiveStack.add(e);
                        }
                    }
                    String fullPath = buildCurrentPath(effectiveStack, key.toLowerCase());
                    if (lowerCaseUpdates.containsKey(fullPath)) {
                        String[] vc = splitValueAndComment(commentedMatcher.group(3));
                        String formattedVal = formatYamlValue(lowerCaseUpdates.get(fullPath), vc[0]);
                        String commentPart = (vc[1] != null && !vc[1].isBlank()) ? " " + vc[1] : "";
                        result.add(leadingSpaces + key + ": " + formattedVal + commentPart);
                        continue;
                    }
                }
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

            Matcher kvMatcher = KV_PREFIX_PATTERN.matcher(line);
            if (kvMatcher.matches()) {
                String leadingSpaces = kvMatcher.group(1);
                String key = kvMatcher.group(2);
                String[] vc = splitValueAndComment(kvMatcher.group(3));
                String oldVal = vc[0];
                String comment = vc[1];

                String fullPath = buildCurrentPath(sectionStack, key.toLowerCase());
                if (lowerCaseUpdates.containsKey(fullPath)) {
                    String newVal = lowerCaseUpdates.get(fullPath);
                    String commentPart = (comment != null && !comment.isBlank()) ? " " + comment : "";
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

    /** 引号感知的 value / 行尾注释拆分，防止引号内含 '#' 的密码或值被截断 */
    private static String[] splitValueAndComment(String rest) {
        if (rest == null || rest.isEmpty()) {
            return new String[] { "", null };
        }
        boolean inDouble = false;
        boolean inSingle = false;
        for (int i = 0; i < rest.length(); i++) {
            char c = rest.charAt(i);
            if (c == '\\' && inDouble && i + 1 < rest.length()) {
                i++;
                continue;
            }
            if (c == '"' && !inSingle) {
                inDouble = !inDouble;
            } else if (c == '\'' && !inDouble) {
                inSingle = !inSingle;
            } else if (c == '#' && !inDouble && !inSingle) {
                if (i == 0 || Character.isWhitespace(rest.charAt(i - 1))) {
                    return new String[] { rest.substring(0, i).trim(), rest.substring(i).trim() };
                }
            }
        }
        return new String[] { rest.trim(), null };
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
        // 剥离 CR/LF 防止 YAML 多行结构注入
        String safe = newVal.replace("\r", "").replace("\n", "");
        boolean wasDoubleQuoted = oldVal != null && oldVal.startsWith("\"") && oldVal.endsWith("\"") && oldVal.length() >= 2;
        if (wasDoubleQuoted || needsQuoting(safe)) {
            return "\"" + safe.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
        }
        return safe;
    }

    private static boolean needsQuoting(String val) {
        if (val.isEmpty()) {
            return false;
        }
        if (Character.isWhitespace(val.charAt(0)) || Character.isWhitespace(val.charAt(val.length() - 1))) {
            return true;
        }
        if (val.contains("#") || val.contains(": ") || val.endsWith(":")
                || val.indexOf('"') >= 0 || val.indexOf('\'') >= 0) {
            return true;
        }
        char first = val.charAt(0);
        return first == '[' || first == ']' || first == '{' || first == '}'
                || first == '*' || first == '&' || first == '!' || first == '%'
                || first == '@' || first == '`' || first == '|' || first == '>'
                || val.startsWith("- ") || val.startsWith("? ");
    }
}

