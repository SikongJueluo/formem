# ReMe 0.4.2.3 的模型调用与 formem Observer

2026-12-16 调研。**建议让 formem 的后台 Observer 复用 ReMe 的命名模型组件，直接请求结构化结果。** formem 负责选择同项目的证据、划分情景、核对出处和写入。模型只能提出候选。第一版不需要启用原生自动写回，也无需另建一套模型客户端。

[项目依赖](<../../pyproject.toml#L9-L15>)固定 ReMe 0.4.2.3。正文按[同版源代码](https://github.com/agentscope-ai/ReMe/tree/v0.4.2.3)和已部署 Nix 包内的 AgentScope 2.0.11 核对。项目虚拟环境里 ReMe 和 AgentScope 模型模块与 Nix 包相同。上游[主分支配置文档](https://raw.githubusercontent.com/agentscope-ai/ReMe/main/docs/en/configuration.md)涉及更新的依赖版本，下面的调用次数只适用于实测配置。

## 复用到哪一层

| 层次 | 核实结果 | 对 Observer 的意义 |
| --- | --- | --- |
| [ReMe 模型组件](https://github.com/agentscope-ai/ReMe/blob/v0.4.2.3/reme/components/as_llm/__init__.py#L85-L206) | 首次访问 `.model` 时初始化提供方。已注册 OpenAI、Anthropic、DashScope、DeepSeek、Gemini、Moonshot、Ollama 和 xAI。 | 可单独配置 `components.as_llm.observer`，选择模型、地址和凭据。后端已注册不保证某台机器的依赖、端点或模型支持所需的工具调用。 |
| [组件绑定](https://github.com/agentscope-ai/ReMe/blob/v0.4.2.3/reme/components/base_component.py#L116-L193) | 自定义 `BackgroundJob` 可以用 `self.bind("observer", BaseAsLLM, optional=True)`。缺少该组件时得到 `None`。 | 按名字选择，缺配置时可以跳过，不需要回退到 `default`。模型调用放在独立后台任务里，保留[现有接收和候选形成](<../../src/formem/jobs.py#L19-L82>)。 |
| [AgentScope 模型接口](<../../.venv/lib/python3.13/site-packages/agentscope/model/_base.py#L615-L751>) | `generate_structured_output` 让模型调用一个返回结构化数据的函数，然后按 JSON Schema 或 Pydantic 校验参数。 | 可以限定字段和证据编号。这个函数只承载返回值，无需授予模型文件读写工具。目标端点必须支持相应的函数调用。 |
| [ReMe Agent 封装](https://github.com/agentscope-ai/ReMe/blob/v0.4.2.3/reme/components/agent_wrapper/as_agent_wrapper.py#L374-L394) | `reply(..., output_schema=...)` 在对话完成后再次调用结构化输出，并[保存会话状态](https://github.com/agentscope-ai/ReMe/blob/v0.4.2.3/reme/components/agent_wrapper/as_agent_wrapper.py#L514-L554)。 | 对固定批次的情景提炼，首选直接调用模型。若以后需要 Agent 自主多步查证，再评估额外的会话副本、调用预算与工具权限。 |

## 原生记忆流程的边界

- [Auto Memory](https://raw.githubusercontent.com/agentscope-ai/ReMe/v0.4.2.3/docs/en/auto_memory.md) 同一天、同一会话最多维护一张主题卡，保存的会话记录会省略工具结果块与 Base64 数据块。[写入流程](https://github.com/agentscope-ai/ReMe/blob/v0.4.2.3/reme/steps/evolve/auto_memory.py#L608-L679)先保存会话，再让 Agent 用工具创建或更新笔记。这种粒度无法直接表达同一会话中的多个独立问题，保存下来的文本也不足以还原一次失败和修正。
- [Auto Dream](https://raw.githubusercontent.com/agentscope-ai/ReMe/v0.4.2.3/docs/en/auto_dream.md) 扫描日期窗口内发生变化的每日笔记，跨文件提炼方法、个人信息和概念，写到 `digest/`。可借鉴它的来源引用、修正旧结论和失败后重试机制。它读取的是整个记忆库内符合条件的文件，无法直接保证按项目选取输入。
- [formem 的范围查询](<../../src/formem/scope.py#L98-L120>)只约束情景候选。普通笔记在整个记忆库共享。若模型将项目经历直接写成普通笔记，其他项目就可能召回它。建议由 formem 在调用前确定项目，写入时根据已核验的事件确定归属，拒绝模型自行扩大范围。

## 隔离实测

使用日常服务所用的 Nix Python，加载 ReMe 0.4.2.3、AgentScope 2.0.11 和 formem 0.1.0。临时工作区中启动真实 `Application`，注册一个临时 `BackgroundJob`。本机回环地址模拟 OpenAI Chat Completions，固定回复并统计收到的 HTTP 请求。关闭流式输出，模型层与客户端的网络重试均设为 0。只用合成对话，未读取日常记忆，也未请求外部模型。

| 模拟条件 | 观测结果 |
| --- | --- |
| 命名模型直接生成符合要求的结构 | 1 次请求，返回结构和用量字段，未产生 AgentScope 会话文件。默认模型始终未初始化。 |
| 同一模型、同一输入和结构，改走 `agent_wrapper.reply` | 2 次请求，产生 1 份 AgentScope 会话文件。 |
| 只回普通文本，或缺必填字段 | 两种情况各请求 3 次后抛出 `StructuredOutputError`。显式指定 `tool_choice` 再测缺字段，只请求 1 次就拒绝。 |
| 模型端返回 503 | 调用抛错。探针捕获后，原有 `ingest_turn` 仍返回 `accepted`，随后 `search_scoped` 命中，未增加模型请求。 |
| 移除 `observer` 组件 | 可选绑定为空，主动跳过，0 次模型请求。相同的写入与范围召回仍通过。 |

[结构化调用的策略切换](<../../.venv/lib/python3.13/site-packages/agentscope/model/_base.py#L467-L533>)与网络重试分开计算。实际请求数还取决于提供方、模型和参数，不能据此估算真实费用。未配置和运行时出错可以分别处理。[无效的后端名](https://github.com/agentscope-ai/ReMe/blob/v0.4.2.3/reme/application.py#L105-L136)在应用构造阶段就可能报错，部署前需单独检查。

### 合法引用也可能指向错误结论

合成样本中，第 1 轮助手建议暂存记录，第 2 轮用户说「同意」，助手随后才提到检索范围。模拟端点分别返回以下内容。

| 条件 | 实测结果 |
| --- | --- |
| 只要求证据字段是整数数组，返回 `[99]` | 通过。格式正确，引用不存在。 |
| 将证据编号限定为本批的 `1` 和 `2` | `[99]` 被拒绝，`[1, 2]` 通过。 |
| 编号限定不变，返回 `[1, 2]` 和「用户同意全局召回所有项目的对话」 | 仍然通过。该说法缺乏原文依据。 |

这组对照验证了校验器的边界。错误结论由模拟端点刻意构造，不能据此判断真实模型的理解能力。建议让模型分别引用提议、确认和执行反馈。formem 校验编号、角色、先后顺序和项目归属，无法确定指代的内容保留为待核实判断。后续可更换「同意」前后的提案，实测目标模型能否正确判断确认对象。

## 部署与隐私

[本机服务声明](<../../../../.config/nixos/home/ai/reme.nix#L28-L44>)启用 formem，关闭日志及三个自动调用模型的后台任务，未声明 Observer 的模型或凭据。[ReMe 默认配置](https://github.com/agentscope-ai/ReMe/blob/v0.4.2.3/reme/config/default.yaml#L958-L970)中的模型名不代表端点已经可用。本次未修改服务配置。

建议默认无模型时保持原有行为。只向明确配置的端点发送同项目、同会话中必要且已脱敏的材料，避免转发整份轨迹、凭据或无关工具输出。运行时失败保留原始证据，按批次控制重试和费用。直接调用和封装调用的差别已验证，真实模型的跨轮归因准确率、长上下文表现、延迟和费用仍需另测。
