# Agent-Alfred

**在本机管理会话、记忆和工具，从终端或 Dashboard 与模型协作。**

Agent-Alfred 是本地优先的单用户 AI 助手。CLI 与浏览器共用一个运行进程；你可以继续历史对话、管理长期记忆、接入自定义模型端点，并查看每次运行的过程、保存状态和费用。本地优先指状态保存在本机，模型请求仍会发往你配置的服务。

[快速开始](#快速开始) · [自定义模型端点](#自定义模型端点) · [常用操作](#常用操作) · [开发文档](docs/dashboard.md) · [CI](https://github.com/nineofoursyrup/Agent-Alfred/actions/workflows/ci.yml)

[![Agent-Alfred Dashboard：左侧十页导航、中央总览和右侧主对话面板](docs/assets/overview-1440x900.jpg)](docs/assets/overview-1440x900.jpg)

*Dashboard 总览实图，来自受控离线验收；对话、指标和金额为测试数据。点击查看原图。*

## 目前可以做什么

- **终端与 Web 聊天**：单次提问、交互对话、继续已有会话；Dashboard 提供跨页保留的主对话面板。
- **管理模型与连接**：使用内置端点，或在界面中新增、编辑、删除自定义端点；支持手动模型、可选标准目录及主／辅助模型指派。
- **维护长期记忆**：查看和编辑语义／情景记忆，提炼与遗忘，维护 Markdown 镜像，并按明确来源生成聚合草稿。
- **使用工具与 Skill**：管理工具可用性和授权，接入 MCP，明确选择或自动选择本地 Skill。
- **追踪实际运行**：查看 Run、Step、Attempt、Graph 路径、消息分流统计、trace 导出和用量账本；通过只读 SQL 控制台诊断本地数据。

## 快速开始

需要 **Python 3.14+** 和 **uv**。日常使用不需要 Node.js 或前端构建；Dashboard 的 HTML、CSS、JavaScript 随 Python 包提供。

### 1. 安装

```sh
git clone https://github.com/nineofoursyrup/Agent-Alfred.git
cd Agent-Alfred
uv sync --locked
```

已有仓库时，在项目根目录执行 `uv sync --locked` 即可。需要 MCP 支持时使用：

```sh
uv sync --locked --extra mcp
```

### 2. 配置模型

首次创建本地环境文件；已有 `.env` 时跳过复制：

```sh
cp -n .env.example .env
```

用编辑器打开 `.env`，填写所用服务的密钥。全新状态目录默认指派 **`opencode-go / deepseek-v4-flash`**，使用 `OPENCODE_API_KEY`。已有状态目录保留保存的模型指派。

| 内置端点／集成 | 环境变量 |
| --- | --- |
| OpenCode Go / OpenCode Zen | `OPENCODE_API_KEY` |
| Anthropic | `ANTHROPIC_API_KEY` |
| OpenAI | `OPENAI_API_KEY` |
| DeepSeek | `DEEPSEEK_API_KEY` |
| xAI | `XAI_API_KEY` |
| Tavily 搜索，可选 | `TAVILY_API_KEY` |

未使用的变量保持空白。使用其他模型时，启动后还需在“模型”页钉选并指派；**填写密钥不会自动切换模型**。也可以先启动 Dashboard，再按[自定义模型端点](#自定义模型端点)接入自己的服务。

### 3. 启动并开始对话

```sh
uv run --locked agent-alfred --serve
```

打开 [http://127.0.0.1:7717/](http://127.0.0.1:7717/)，默认进入“总览”：

1. 在“连接”核对端点配置，在“模型”核对主模型指派。
2. 打开“收件箱”，点击“新建会话并打开主对话”，或显式继续已有会话。
3. 输入消息，`Enter` 发送，`Shift+Enter` 换行。中文组词期间的 `Enter` 用于确认候选词。
4. 到“运行”查看结果、过程、费用和记录状态。

发送消息或点击“测试真实调用（可能计费）”会调用所选模型，可能计费。目录读取成功只表示拿到了目录，不证明推理兼容性。停止服务使用启动终端中的 `Ctrl+C`；关闭网页不会停止进程。

### 选择启动方式

| 用途 | 命令 | 退出方式 |
| --- | --- | --- |
| 终端聊天，同时使用 Dashboard | `uv run --locked agent-alfred` | 空输入行按 `Ctrl+D` |
| 只运行 Dashboard | `uv run --locked agent-alfred --serve` | `Ctrl+C` |
| 单次消息 | `uv run --locked agent-alfred -m "你好"` | 完成后退出 |
| 查看全部参数 | `uv run --locked agent-alfred --help` | 自动退出 |

这些命令各自启动进程。**同一状态目录只能运行一个实例**；一次只接受一个 Run，终端、浏览器与真实调用测试共用此限制。

在 REPL 等待输入时，`Ctrl+C` 取消当前输入并回到提示符；空输入行按 `Ctrl+D` 才会退出并关闭该进程的 Dashboard。

## 自定义模型端点

当前版本已支持在 Dashboard 中管理自定义端点，无需修改源码。内置端点保持只读。

1. 在“连接”页的“新建自定义端点”表单中填写显示名和 **Base URL**，地址也可选择“环境变量引用”来引用环境变量。
2. 认证选择“密钥环境变量”并填写密钥的**变量名**，或为免密服务选择“无需密钥”。浏览器不接收密钥值。
3. 目录默认关闭；点击“保存新端点”保存后，在“模型”手动添加服务提供的模型 ID，并选择 **OpenAI Chat Completions** 或 **Anthropic Messages**。
4. 保存并钉选，再指派为主模型或辅助小模型，然后发起对话。

可选标准目录支持查询、分页、刷新及缓存；目录不可用时，已有钉选和手动模型仍保留。保存端点和钉选模型本身不发起推理请求。

- Base URL 填服务基址，可带路径前缀；不要附加 `/chat/completions`、`/messages` 等操作路径。
- 公网地址使用 HTTPS；回环或允许的私网地址可用 HTTP(S)。具体服务是否兼容，应由实际调用确认。
- 编辑配置只影响后续获准的 Run；进行中的 Run 保留已捕获的配置。删除前需解除主／辅助指派及钉选引用，历史运行和账目保留。
- 当前支持上述两种协议，**不支持 OpenAI Responses**。

安装升级、环境重读、目录规则、删除和保存失败恢复见[自定义模型端点使用说明](docs/custom-model-endpoints.md)。

## Dashboard 页面

页面地址接在 `http://127.0.0.1:7717` 后。主对话在切页时保留；浏览器标签页各自保留所选会话和草稿，终端与网页不会自动选择同一个会话。

| 页面 | 路径 | 用途 |
| --- | --- | --- |
| 总览 | `/overview`，根路径 `/` 也进入此页 | 实例指标、静态架构说明、最近运行 |
| 收件箱 | `/inbox` | 会话、消息和继续对话 |
| 运行 | `/runs` | 结果、过程、Graph 路径和记录状态 |
| 记忆 | `/memory` | 语义／情景记忆、提炼、镜像及 Skill 目录 |
| 模型 | `/models` | 目录、手动模型、钉选、指派及推理测试 |
| 连接 | `/connections` | 内置／自定义端点、集成、MCP 和环境重读 |
| 行为 | `/behaviour` | 消息分流、只读拓扑、统计和手动聚合 |
| 工具 | `/tools` | 能力来源、可用性和调用授权 |
| 用量账本 | `/ops` | Token、费用、工具请求和历史账目 |
| 数据库 | `/database` | 只读 SQL 诊断 |

运行结局与记录状态分别显示；回复完成不等于已保存。精确金额、估算金额和未知费用也分别呈现，未知不会当作零。

## 常用操作

以下命令在项目根目录执行。它们启动独立实例，不会向已有 Dashboard 进程提交请求；先退出占用同一状态目录的实例。

### 继续会话

从“收件箱”复制完整 Session ID：

```sh
uv run --locked agent-alfred --session '替换为完整Session-ID'
```

加上 `-m "继续刚才的话题"` 可只追加一条消息。Session 必须存在于所选状态目录；未知 ID 会报错，不会新建同名会话。

### 控制一次请求的预算

```sh
uv run --locked agent-alfred \
  --max-steps 8 \
  --max-tokens 2048 \
  --overall-deadline 120 \
  --per-attempt-timeout 30 \
  -m "给我一份简洁的项目检查清单"
```

Run 是一次完整请求，Step 是一次逻辑模型响应及其工具批次，Attempt 是一次真实网络往返。重试和流式回退会增加 Attempt；上述参数限制步骤、输出和时间，不是金额硬上限。

<details>
<summary>更多操作：流式请求、人格、聚合、Skill 与消息分流</summary>

**流式请求**

```sh
uv run --locked agent-alfred --stream
```

`--stream` 控制对模型的请求方式。终端仍在 Run 结束后打印结果，实时过程可在 Dashboard 查看；`--no-stream-fallback` 禁止流式失败后回退到非流式请求。

**人格和工作记忆**

准备非空 UTF-8 人格文件后运行：

```sh
uv run --locked agent-alfred \
  --persona-file "$HOME/alfred-persona.txt" \
  --working-memory-rounds 10
```

`--working-memory-rounds 0` 不携带最近会话轮次，但不会删除历史或关闭长期记忆检索。终端 REPL 为逐行输入；需要多行消息时使用 Dashboard，或将多行文本作为 `-m` 的一个引号参数。

**生成聚合草稿**

```sh
uv run --locked agent-alfred \
  --session '替换为完整Session-ID' \
  --aggregate "整理这个项目的现状和待办" \
  --keywords "项目 待办" \
  --sources semantic,episodic,history
```

聚合会调用模型。`--aggregate` 必须搭配 `--session`，不能与 `-m`、`--serve` 同用。来源可选 `semantic`、`episodic`、`history`，默认包含三者；`--sources ''` 表示不选来源。

**使用 Skill**

按[Skill 使用说明](docs/skills.md)安装本地流程后，在消息第一行指定名称，下一行填写任务：

```text
/skills checklist
请整理我这次搬家的准备步骤。
```

**查询与切换消息分流**

REPL 与 `-m` 单次消息调用均支持以下本地命令，也可在“行为”页操作：

```text
/behaviour status
/behaviour on <revision>
/behaviour off <revision>
/behaviour recover <revision> <fingerprint>
```

先查状态，再填返回的当前 `revision`（配置异常需要备份并恢复为关闭时使用 `recover` 及返回的 `fingerprint`）；每次修改后重新读取。该开关控制消息分流。当前没有 `/help`、`/exit`、`/quit` 控制命令，这些文本会作为普通消息提交；命令行帮助使用 `--help`。

</details>

<details>
<summary>参数默认值与环境变量</summary>

运行参数优先级为 **CLI 参数 > 启动进程环境 > `.env` > 内置默认值**。非法值启动即报错。

| 参数 | 默认值 | 环境变量／说明 |
| --- | --- | --- |
| `--port` | `7717` | Dashboard 端口 |
| `--state-dir` | `~/.agent_alfred/` | `AGENT_ALFRED_HOME` |
| `--session` | 新建会话 | 继续已有 Session |
| `--max-steps` | `8` | `AGENT_ALFRED_MAX_STEPS`；`0` 不调用模型 |
| `--max-tokens` | 不显式指定 | `AGENT_ALFRED_MAX_TOKENS`；适配器／端点可能有默认值 |
| `--overall-deadline` | 不设总时限 | `AGENT_ALFRED_OVERALL_DEADLINE_S`，秒 |
| `--per-attempt-timeout` | `60` 秒 | `AGENT_ALFRED_PER_ATTEMPT_TIMEOUT_S` |
| `--stream` / `--no-stream` | 关闭 | `AGENT_ALFRED_STREAM` |
| `--stream-fallback` / `--no-stream-fallback` | 开启 | `AGENT_ALFRED_STREAM_FALLBACK` |
| `--working-memory-rounds` | `20` | `AGENT_ALFRED_WORKING_MEMORY_ROUNDS`；允许 `0` |
| `--input-character-limit` | `64000` | `AGENT_ALFRED_INPUT_CHARACTER_LIMIT`，字符上限 |
| `--gate-input-character-limit` | 继承一般输入上限 | `AGENT_ALFRED_GATE_INPUT_CHARACTER_LIMIT` |
| `--persona-file` | 内置人格 | `AGENT_ALFRED_PERSONA_FILE` |

布尔值接受 `1/true/yes/on` 或 `0/false/no/off`。完整变量见 [.env.example](.env.example)；所有 CLI 选项以 `uv run --locked agent-alfred --help` 为准。

`.env` 从启动目录向父目录查找，`--state-dir` 不决定它的位置。“连接”页的“重新读取 .env”只重读启动时选中的文件，且不覆盖启动进程中已有的同名环境变量。若启动时未找到 `.env`，之后创建需重启；步骤数、时间预算、人格等运行参数修改后也需重启。

</details>

## 本地数据与升级

默认状态目录为 `~/.agent_alfred/`，主要内容如下：

| 路径 | 内容 |
| --- | --- |
| `db.sqlite3` | 会话、记忆、运行索引和相关记录 |
| `model_settings.json` | 自定义端点、模型钉选与指派 |
| `traces/` | Run 追踪文件 |
| `dashboard.json` | 当前实例的 PID、端口和标识 |
| `dashboard.lock` | 同一状态目录的进程锁 |

第二个实例必须同时使用不同的状态目录和端口：

```sh
uv run --locked agent-alfred --serve \
  --state-dir "$HOME/.agent_alfred_demo" \
  --port 7718
```

`AGENT_ALFRED_HOME` 也可指定状态目录，值须为绝对路径；写入 `.env` 时不能用 `~`。不同状态目录隔离会话、记忆与模型设置，凭据仍来自启动环境及选中的 `.env`。

升级前正常停止进程，备份整个状态目录；更新源码和依赖后使用原目录启动。数据库会前向迁移，旧 Run 缺少端点来源时显示 unknown，不按现配置补造。模型设置 schema 1 启动时只读兼容，首次成功修改才写为 schema 2；恢复旧版本前须核对数据兼容性。凭据文件单独保管，不提交 `.env`。

## 当前边界

- **本机单用户**：Dashboard 只监听 `127.0.0.1`，没有远程多用户及登录鉴权方案；当前入口为 CLI 和 Web。
- **终端为逐行 REPL**：没有全屏 TUI 或逐 Token 终端呈现；无 `--tui`、`--model`、`--api-key` 参数，模型在 Dashboard 指派。
- **两种调用协议**：Chat Completions 与 Anthropic Messages；目录可见不代表所有模型都支持调用。
- **工程验收已完成，真实兼容性按服务确认**：当前交付含十页 Dashboard 和自定义模型端点。离线测试与 CI 不证明特定 provider 的真实质量、连通性或计费；验收含义见[当前工程验收合同](docs/acceptance/AGENT-ONLY-CLOSEOUT.md)。
- **移动端验证范围有限**：已覆盖窄视口与触控模拟；iOS Safari 和真实移动软键盘尚未验收。

## 常见问题

| 现象 | 处理方法 |
| --- | --- |
| `uv` 不存在或 Python 版本过低 | 安装 uv 和 Python 3.14+，再执行 `uv sync --locked` |
| 端口或状态目录被占用 | 使用已有实例，或同时更换 `--state-dir` 与 `--port` |
| Dashboard 打开但模型未配置 | 核对指派端点的凭据变量、Base URL，重读环境或重启 |
| 填了新密钥却仍用旧模型 | 在“模型”页钉选并指派，密钥不改变指派 |
| `Busy: a Run is already in progress.` | 等待当前 Run 和记录收尾完成；请求不自动排队 |
| `Admission failed (unknown_session)` | 核对完整 Session ID 与状态目录 |
| 发送按钮不可用 | 显式新建／继续会话，并检查连接、忙碌和记录服务提示 |
| 回复未保存或 `Recording unavailable` | 到“运行”核对记录状态，保留回复并排查本地存储 |
| 端点保存结果未知或 `saved / not_applied` | 按[端点恢复说明](docs/custom-model-endpoints.md#保存结果与恢复)核对，避免盲目重复提交 |

macOS 可用 `lsof -nP -iTCP:7717 -sTCP:LISTEN` 查看默认端口监听进程；当前实例信息位于状态目录的 `dashboard.json`。

## 开发与进一步阅读

日常使用只需 Python 环境；开发及浏览器验证另需 Node.js 22 和 Playwright。

```sh
uv sync --locked --extra dev --extra mcp
npm ci --ignore-scripts
npx playwright install chromium
```

Python、浏览器、构建与安装检查以 [CI 工作流](.github/workflows/ci.yml)为准，常用命令见[Dashboard 开发与验证](docs/dashboard.md)。默认测试排除 `requires_key`，不会把真实密钥测试作为离线门禁。

- [自定义模型端点：配置、升级、目录与恢复](docs/custom-model-endpoints.md)
- [Skill：安装、明确选择与自动选择](docs/skills.md)
- [环境变量模板](.env.example)
- [消息分流统计](docs/routing-statistics.md)
- [领域术语与运行语义](CONTEXT.md)
- [设计决策记录](docs/adr/)
