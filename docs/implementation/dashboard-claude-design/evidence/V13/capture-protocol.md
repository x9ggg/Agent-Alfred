# V13 取证方法

候选、输入哈希及环境见 `audit/initial-state.json`、`audit/candidate-inputs.json`、`audit/browser-environment.json`。本目录是一次性验收证据，不增加永久 token 断言或浏览器测试。

1. 在干净的固定候选 worktree 安装锁定依赖：`uv sync --extra dev --extra mcp --locked`、`npm ci --ignore-scripts`。
2. 使用现有 `tests/browser/server.py --port 18363` 启动真实 Dashboard，默认生成临时状态目录。经页面显式新建会话、发送长中文／长标识消息，模型为现有 `BrowserModel`。通过 `/api/memory/commands` 和当前 CSRF 保存三条语义记录，结果见 `audit/seed-result.json`。没有改生产 DOM 来伪造数据。
3. 原稿由 `python -m http.server 18364 --bind 127.0.0.1 --directory docs/design/issue-122/reference` 提供。用浏览器实际点击 Overview、Loop 48、Memory 126、Graph on、Ops pass、Tools 14、Database state.db。原稿运行时可访问其既有 CDN；它没有进入生产包。
4. 通过 `cua` 内置浏览器截图。视口能力作用于选中的标签页，因此拍产品时保持单一目标页；原稿另开后重新明确设置尺寸。每组必须先读 `innerWidth/innerHeight`，归档时再次用 JPEG 像素尺寸核对文件名。
5. 页面路由为 overview、inbox、runs、memory、models、connections、behaviour、tools、ops、database。保存 DOM/ARIA 快照、原始 JPEG 和元素计算样式；等待真实内容加载。运行详情、展开拓扑、总览架构、账本汇总、SQL 结果和模型表单另拍。`previews/` 仅为原图缩略／并排组合，权威原始图在 `screenshots/`。
6. 补充 Ops 使用 `tests/browser/ops_migration_server.py --port 18365 --state <临时目录>`，标准输入发送 `mixed`。先创建一个真实快照，再只改变视口；避免每张图重新创建快照。其精确、估算、未知值来自项目既有离线账目 fixture。
7. Safari 打开同一服务，使用原生网页“放大”到 200%，通过页面菜单百分比确认。在每页操作一个相关控件，再保存原生 PNG 与 AX 状态；运行详情定位既有会话并编辑未发送草稿。主对话局部滚动到保存状态。完成后清空草稿、恢复 100%。
8. 临时开启 macOS“无障碍 → 动态效果 → 减弱动态效果”。浏览器媒体查询实际为 true 后，遍历每页全部 DOM 元素和 `::before`／`::after`，记录非 none 动画或非零过渡；全部为空。恢复原来的 off 并确认媒体查询 false。
9. 执行既有定向测试与 wheel 资源检查，复用同候选成功 CI。`scripts/audit_assets.py` 从仓库根目录运行，需要测试服务在 18363、已构建 wheel 在 `.scratch/v13/dist/`；输出在 `.scratch/v13/`。它将公开资源与空 `.gitkeep` 明确区分。
10. 归档后检查相对文件链接、图片像素尺寸、候选输入无变化和每个证据文件 SHA-256。无效首次捕获与配额失败保留在 `failures/`，不计入通过样本。

原生截图包含浏览器外框，四尺寸 JPEG 只包含网页视口，两者不能混算。图示、SQL 表和主对话的有名称局部滚动区允许滚动；整页和中央内容区的横向溢出另行计算。

## P2 模型表单补证

本轮沿用同一候选及现有 `tests/browser/server.py --port 18363`，新建临时状态而不复用已结束的旧实例。默认已钉选主模型为 `opencode-go / deepseek-v4-flash`；必须按“已钉选 · 当前主模型”定位其详情，不使用另一个未钉选的 `opencode` 同名候选。

展开详情后，每个规定视口先核对实际 `innerWidth`、`innerHeight` 与 DPR 1，再从详情摘要用真实 Tab 走完 13 个可用控件：两个指派按钮、六个字段、五个保存按钮。当前无线路覆盖，“保存线路”禁用并被正常跳过。每步只读采集 activeElement、模型身份、details.open、focus-visible、3px outline、控件矩形、中心命中元素和整页／中央区溢出；显示名焦点保存为 `models-fields-{size}.jpg`，末尾保存 output 焦点保存为 `models-fields-save-{size}.jpg`，对应 DOM 快照按同名保存。

不修改字段或提交设置，不调用 provider。`audit/models-fields-keyboard.json` 记录四尺寸共 52 步、六字段最终空值、六个保存按钮的可用性以及未变化的 revision 0。`failures/models-fields-first/` 保留首次误拍四图、快照与布局声明，原图不再作为有效表单证据。完成后恢复浏览器临时视口；本轮无需重做既有原生缩放、系统减少动效或无代码变化的全量门禁。
