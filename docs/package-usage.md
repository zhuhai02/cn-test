
> 本文件由 `package.ps1` 复制为交付包内的 `usage.md`；交付包 = 项目根 `package\` 目录，或 `target\cn-test-pkg.tar`。
> 重新生成：在项目根执行 `.\package.ps1`（编译 + 同步 + 打 tar；`-SkipBuild` 仅同步，`-NoTar` 不打 tar）。

### 2.5 启动、停止与验证

#### 1. 启动命令

- **Linux / 统信 / 麒麟操作系统**（推荐后台静默启动）：
  ```bash
  tar -xf cn-test-pkg.tar
  cd /opt/cn-test/
  
  # 后台启动，强制 UTF-8 编码，显式指定加载同目录下的 application.yml
  nohup java -Dfile.encoding=UTF-8 -jar -Dlogging.config=file:./logback-spring.xml cn-test-0.0.1.jar --spring.config.location=./application.yml > /dev/null 2>&1 &
  ```

- **Windows 操作系统**：
  ```cmd
  cd D:\cn-test
  java -Dfile.encoding=UTF-8 -jar -Dlogging.config=file:./logback-spring.xml cn-test-0.0.1.jar --spring.config.location=./application.yml
  ```

#### 2. 停止命令

- **Linux**：

  ```bash
  ps -ef | grep cn-test-0.0.1.jar | grep -v grep | awk '{print $2}' | xargs kill -9
  ```

- **Windows**：
  ```cmd
  for /f "tokens=5" %a in ('netstat -ano ^| findstr 8081') do taskkill /F /PID %a
  ```

#### 3. 验证启动成功
服务启动后，在日志（`logs/application.log`）中输出：
```text
Adding welcome page: class path resource [static/index.html]
Tomcat started on port 8081 (http) with context path '/'
```
在浏览器打开：**`http://<目标机器IP>:8081`**，顶部状态徽标显示连接就绪即表示部署完成。

#### 4. 控制台令牌（可选）
`application.yml` 中 `tlqcn.console.token` 默认为空，表示不鉴权（仅限可信内网）。若配置了令牌，页面首次打开会提示输入（保存在浏览器 localStorage），直接调用 REST 接口时需携带请求头 `X-Console-Token: <令牌>`。

#### 5. 运行产物
- 测试结果落盘目录由 `tlqcn.runner.result-dir` 指定，默认 `results/`（相对工作目录），内含 `results.json`，重启后历史结果可恢复；
- 报告导出：`GET /api/test/report?format=md|html&runId=<运行ID>`；
- 日志位于 `logs/`。

#### 6. 用例开关
各协议总开关（`tlqcn.*-test-config.enabled`）默认均为 `false`；总开关打开后，只有子项开关为 `true` 的用例才会参与启动自跑（`run-all`）。通过 REST `/api/test/run/{caseKey}` 或 `/api/test/run-batch` 可不受开关限制单独执行任意用例。

---