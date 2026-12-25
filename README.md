# 本地阅读

一个只打开本机文件的简易 iOS 阅读器。没有在线书库，也不会下载远程图书。支持 TXT、EPUB 和 PDF。朗读使用 Microsoft Edge 的免费公共神经语音服务，可以在应用里挑选声音。

这个仓库原来的 `ElasticSearch-OriginalAPI/` 示例没有改动。

## 打开本地文件

1. 安装应用后，点右上角的文件夹按钮。
2. 在系统文件选择器里选 iPhone 或 iPad 上的 TXT、EPUB 或 PDF。文件会复制进应用自己的文稿目录。
3. 也可以在“文件”App 里把电子书共享或复制到“本地阅读”。
4. 点一本书开始阅读。目录、字号和阅读进度都在阅读页。

阅读正文只来自这些本地文件。朗读时，应用会把当前段落发到下面的语音服务，用来换回音频。

## 朗读和选声音

用户原先写的名称是 **HTTS**。检索后没有找到一个真实存在、免费公开、并且就叫 HTTS 的文本转语音 API。名称容易和 HTTPS 混淆。按“免费公共接口、可选 AI 声音”这一要求，应用改用目前广泛使用的 Microsoft Edge 在线朗读服务。它不需要 API key。

来源：

- 语音服务说明与客户端实现：https://github.com/rany2/edge-tts
- 声音列表：https://speech.platform.bing.com/consumer/speech/synthesize/readaloud/voices/list?trustedclienttoken=6A5AA1D4EAFF4E9FB37E23D68491D6F4
- 合成连接：`wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1`
- iOS 客户端库：https://github.com/herrkaefer/SwiftEdgeTTS （1.4.0）

这是 Edge 浏览器“大声朗读”使用的服务，不是 Microsoft 单独发布的开发者 API。服务可以随时变更。

选声音的方法：

1. 在书库页点左上角“声音”，或在阅读页点当前声音名称。
2. 应用会读取 Edge 当前公开的声音列表。每个声音有名称、语言地区和男女声。
3. 可以用搜索框筛选，例如 `zh-CN`、`Xiaoxiao`、`en-US`。
4. 点一个声音即选中，选择会保存下来。默认声音是 `zh-CN-XiaoxiaoNeural`。
5. 同一页可以选较慢、正常或较快。
6. 打开一本书后点“朗读”。朗读需要网络，因为声音在上述在线服务上合成。

如果暂时读不到在线列表，应用会先提供一组已经核对过的常用 Edge 声音，刷新后会换成完整列表。

## 没有 Mac 时怎样编译

GitHub Actions 使用 GitHub 提供的 macOS 机器编译，不需要自己有 Mac。

工作流文件：`.github/workflows/ios-unsigned.yml`

推送到 `master`、针对这些文件的拉取请求，或在 Actions 页面手动运行，都会生成未签名的 `EbookReader-unsigned.ipa`。在该次运行的 Artifacts 里下载。

公开仓库的日志和产物里不要放 Apple ID、密码或证书。这个工作流只生成未签名安装包。

## 免费 Apple ID 签名和安装

不需要付费的 Apple Developer Program。用免费 Apple ID 的 Personal Team，给自己的设备签名安装。限制大约是：

- 签名大约 7 天后失效，需要重新签名并安装
- 最多 3 台设备
- 每台设备同时大约 3 个这样安装的 App
- 不能上架 App Store，也不能用 TestFlight

GitHub 托管的 macOS 机器没有连着你的 iPhone。免费 Apple ID 也没有 App Store Connect API 密钥，双重认证无法在无人值守的编译里完成。所以 CI **不能**用免费 Apple ID 完成签名，也 **不能**直接装到手机上。

工作流会读取下面两个可选 secret，但只检查它们在不在，不会打印内容，也不会拿它们去登录 Apple：

- `APPLE_ID`
- `APPLE_APP_SPECIFIC_PASSWORD`

没有这两个 secret 也可以编译。有了它们，结果仍然是未签名 IPA。

拿到 IPA 之后，在自己的 Windows 或 Mac 上签名安装：

1. 从 https://sideloadly.io/ 安装 Sideloadly，或使用 AltStore。
2. 用数据线连接 iPhone 或 iPad，解锁并信任这台电脑。
3. 在 Sideloadly 里选择下载的 IPA，用你自己的免费 Apple ID 签名并安装。不要把 Apple ID 或密码发到聊天里，也不要提交进仓库。
4. 在设备上打开开发者模式。路径是“设置 > 隐私与安全性 > 开发者模式”。
5. 在“设置 > 通用 > VPN 与设备管理”里信任该开发者。
6. 大约 7 天后应用无法打开时，重新下载最新 IPA，再签名安装一次。

更完整的免费签名说明见 Apple 的账户帮助：https://developer.apple.com/help/account/basics/about-your-developer-account/

## 本地重新生成 Xcode 工程

在 Mac 上：

```bash
brew install xcodegen
cd ios
xcodegen generate
open EbookReader.xcodeproj
```

有 Mac 时，也可以在 Xcode 里登录免费 Apple ID，选择 Personal Team，直接装到已连接的设备上。
