<#
.SYNOPSIS
    一键分离式打包：编译 → 同步到 package\ → 生成 target\cn-test-pkg.tar

.DESCRIPTION
    产物结构与手工维护的 package\ 目录一致（thin jar + lib/ + 外置配置 + 静态页 + 国密密钥 + 使用说明）：
        package\
            cn-test-0.0.1.jar        thin jar（MANIFEST Class-Path 指向 lib/）
            lib\                     全部运行依赖（由 maven-dependency-plugin 复制到 target\lib）
            application.yml          外置配置（启动时 --spring.config.location 加载）
            logback-spring.xml       外置日志配置
            static\index.html        控制台页面副本（jar 内也有一份，便于查看/替换）
            gm_PrivateKey.pem / gm_PublicKey.pem
            usage.md                 来自 docs\package-usage.md

.PARAMETER SkipBuild
    跳过 mvn package，仅同步已有 target\ 产物（用于已构建过、只想重新同步/打 tar 的场景）
.PARAMETER NoTar
    不生成 target\cn-test-pkg.tar
.PARAMETER Offline
    以离线模式（-o）执行 mvn，默认开启；传 -Offline:$false 走在线

.EXAMPLE
    .\package.ps1
    .\package.ps1 -SkipBuild
#>
[CmdletBinding()]
param(
    [switch]$SkipBuild,
    [switch]$NoTar,
    [switch]$RunTests,
    [bool]$Offline = $true
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$root    = $PSScriptRoot
$target  = Join-Path $root 'target'
$pkg     = Join-Path $root 'package'
$res     = Join-Path $root 'src\main\resources'
[xml]$pomXml = Get-Content (Join-Path $root 'pom.xml') -Encoding UTF8
$artifactId  = $pomXml.project.artifactId
$version     = $pomXml.project.version
$jarName = "$artifactId-$version.jar"
$thinJar = Join-Path $target "$jarName.original"

function Step($msg) { Write-Host "==> $msg" -ForegroundColor Cyan }

Push-Location $root
try {
    # 1. 构建（强制重建 jar，避免 jar 插件因"无变更"跳过导致拿到旧包）
    if (-not $SkipBuild) {
        Step 'mvn package'
        # 先清掉旧的 lib，避免 copy-dependencies 不删除已不存在的依赖（如改了 excludeScope）
        if (Test-Path (Join-Path $target 'lib')) { Remove-Item (Join-Path $target 'lib') -Recurse -Force }
        $mvnArgs = @('-q', 'package', '-Dmaven.jar.forceCreation=true')
        if (-not $RunTests) { $mvnArgs += '-DskipTests' }
        if ($Offline) { $mvnArgs = @('-o') + $mvnArgs }
        & mvn @mvnArgs
        if ($LASTEXITCODE -ne 0) { throw "mvn package 失败（exit=$LASTEXITCODE）" }
    }
    foreach ($f in @($thinJar, (Join-Path $target 'lib'))) {
        if (-not (Test-Path $f)) { throw "缺少构建产物 $f，请先执行 mvn package（不要加 -SkipBuild）" }
    }

    # 2. 同步到 package\
    Step "同步到 $pkg"
    New-Item -ItemType Directory -Force $pkg | Out-Null

    Copy-Item $thinJar (Join-Path $pkg $jarName) -Force

    # lib 与 static 用 /MIR 镜像：新增依赖自动补齐、已移除的依赖自动清理
    foreach ($dir in @('lib', 'static')) {
        $srcDir = Join-Path $target $dir
        if ($dir -eq 'static') { $srcDir = Join-Path $res 'static' }
        New-Item -ItemType Directory -Force (Join-Path $pkg $dir) | Out-Null
        & robocopy $srcDir (Join-Path $pkg $dir) /MIR /NFL /NDL /NJH /NJS /NP | Out-Null
        if ($LASTEXITCODE -ge 8) { throw "robocopy $dir 失败（exit=$LASTEXITCODE）" }
    }

    foreach ($f in @('application.yml', 'logback-spring.xml')) {
        Copy-Item (Join-Path $res $f) (Join-Path $pkg $f) -Force
    }
    foreach ($f in @('gm_PrivateKey.pem', 'gm_PublicKey.pem')) {
        Copy-Item (Join-Path $root $f) (Join-Path $pkg $f) -Force
    }
    Copy-Item (Join-Path $root 'docs\package-usage.md') (Join-Path $pkg 'usage.md') -Force

    # 清理运行时残留，保证交付包干净
    foreach ($d in @('logs', 'results')) {
        $p = Join-Path $pkg $d
        if (Test-Path $p) { Remove-Item $p -Recurse -Force }
    }

    # 3. 生成 tar
    if (-not $NoTar) {
        Step '生成 target\cn-test-pkg.tar'
        $tarFile = Join-Path $target 'cn-test-pkg.tar'
        if (Test-Path $tarFile) { Remove-Item $tarFile -Force }
        Push-Location $target
        try {
            & tar -cf $tarFile -C $pkg .
            if ($LASTEXITCODE -ne 0) { throw "tar 失败（exit=$LASTEXITCODE）" }
        } finally { Pop-Location }
    }

    # 4. 摘要
    Step '完成'
    $libCount = (Get-ChildItem (Join-Path $pkg 'lib') -File).Count
    Get-ChildItem $pkg -File | Select-Object Name, Length, LastWriteTime | Format-Table -AutoSize | Out-Host
    Write-Host ("lib: {0} jars" -f $libCount)
    if (-not $NoTar) {
        $t = Get-Item (Join-Path $target 'cn-test-pkg.tar')
        Write-Host ("tar: {0}  ({1:N1} MB)" -f $t.FullName, ($t.Length / 1MB))
    }
    Write-Host "启动方式见 package\usage.md"
}
finally {
    Pop-Location
}
