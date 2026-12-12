# 更新日志

## 维护说明（fork，2026-12-11）

- 本仓库为 reiki99088 维护的 fork（原仓库已停止维护并归档）。
- 移除 `scripts/v1_load_smoke.py` 与 `tests/test_hermes_v1_compat.py`：二者依赖维护者本机的 Hermes 1.0.0 源码参考目录，不可移植。
- README 更新安装地址（`https://github.com/reiki99088/hermes-lark-streaming.git`）、Issue 地址与默认分支（`adapt-1.0`）。
- 插件标题、说明与作者信息改为维护版并注明上游（README 标题区与「来源与上游」「本维护版的改动」「致谢与 License」章节、`plugin.yaml` 的 label/description/author、`pyproject.toml` 的 description/authors/urls、`LICENSE` 新增维护者版权行）；上游为 https://github.com/Aowen-Nowor/hermes-lark-streaming （基线 v2.0.36，`af22d6b`）。版本号不变（2.2.0）。

## v2.2.0（2026-12-10；一轮对话固定一张卡）

> 背景：生产日志 2026-12-10 00:25–00:26（私聊）一轮任务开了 5 张卡，每张 answer_len 30–75 字，正是助手每次调工具前的一句开场说明。根因：宿主 `gateway/stream_consumer.py::_push_update` 在每个工具边界 `_send_or_edit(finalize=True, is_turn_final=False)`，edit 通道落到适配器 `edit_message(finalize=True)`——`is_turn_final` 不下发；未发过的短段甚至以 `send(notify=True)` 首发（与 `_send_final_text` 的回合终值同形）。插件见 finalize 即 `_finalize` 封卡，下一段 `send()` 无活跃卡 → 新建卡。

| 类型 | 问题/功能 | 原因 | 修复/说明 |
|---|---|---|---|
| 行为变更 | 段落边界不封卡 | 适配器层无法从帧本身区分「工具边界段尾」与「回合终值」 | 宿主回合进行中（见下行判据），`handle_edit(finalize=True)` 与 CH_FINAL `send` 只**收口本段**（`_segment_update`），卡保持流式；段文本在下一次活动（工具行/说明行/新段/插话/clarify）时作「💬 说明」行入折叠面板（时序在其后的工具行之前；relay 中继的同文 💬 回声去重） |
| 行为变更 | 运行中正文 = 最近一段说明 | — | 新段开始时上一段只留面板、正文换成本段；回合结束时正文即最终结论，此前的中间说明不在正文重复。最后一段若已因后续活动入面板，封卡时从面板移除（只留正文） |
| 行为变更 | 回合终点才封卡 | 可靠终点只有宿主回合钩子：`base.py::_process_message_in_task` 在 `_send_final_text` 与流式消费者收尾**之后**调 `on_processing_complete`（成功/失败/取消三分支都调）；排队/打断的后续回合由 `run_turn._run_agent_queued_followup` 以同一对钩子包夹 | 适配器覆写 `on_processing_start` / `on_processing_complete`（均先 `await` 基类保留官方飞书处理中表情语义，再 `try/finally` 委托 composer）。`begin_turn` 登记回合并启用新语义；`end_turn` 封卡。**仅在观测到起点钩子的会话启用**；未接钩子的宿主/直调维持旧语义（finalize 即封卡），存量行为与测试零变化 |
| 行为变更 | 无最终文本的回合 | 取消/失败/空回复 | 正文用最后一段说明（从面板移出作正文）> 最后一条 💬 行 > 结局文案（`⏹ 已取消` / `⚠️ 处理失败` / `✅ 已完成`），正文不得为空 |
| 行为变更 | 新回合与插话 | 宿主忙时分流（`run_busy`）：queue / interrupt 打断 → 消息停在 `_pending_messages[session_key]` → 后续回合（起点钩子）；steer 注入 / interrupt 模式 `redirect` 改道 → 并入当前回合，无起点钩子 | 新回合起点钩子到达而旧卡未封（回合锚不同）→「turn boundary seal」：旧卡带已有内容封口，新回合首帧另起新卡并引用新消息。忙时入站消息（`_handle_message_with_guards` 前后探测：会话在 `_active_sessions` 且有活跃卡、非命令）在宿主分流后**未进待处理槽** → 判为插话，面板追加「💬 管理员插话：<前 80 字>」（第 2 轮 #7 改为只认宿主明确的 steer/redirect 接纳证据） |
| 行为变更 | 宿主溢出切分识别 | 官方飞书 `MAX_MESSAGE_LENGTH=8000`，超长回答被流式消费者切成「finalize 前段 + 新消息续段」 | 段尾收口后无任何面板活动即紧跟新消息、且前段 ≥ `_OVERFLOW_HEAD_MIN_CHARS`（3000）→ 拼接进正文（不入面板）；新消息文本延续当前正文（终值全量重投）→ 整体替换（第 2 轮 #8 收紧：见下表） |
| 新增 | 续卡（一轮唯一允许多卡的情况） | 飞书单卡 ~30KB 硬限 | 正文使整卡超过 `_CARD_HARD_BYTE_LIMIT`（**29,000 字节**，管理员指定；第 2 轮起按实际页脚 + 定稿面板实测，见下）时，`_ensure_body_fits` 按段落/换行边界（`split_markdown_for_budget`，第 2 轮重写，不在代码块/表格中间）切分：当前卡写到切点后无页脚封口，自动发续卡（同锚引用、正文首行「（续 2）」「（续 3）」…、不带完整面板——只承载续开后新到的行），页脚只在最后一张卡。宿主仍按首卡消息 id 编辑，前序卡 id 保留在反查表 |
| 新增 | 面板行展示限长 | 长说明/长思考行撑爆面板 | `_PANEL_LINE_DISPLAY_MAX = 300`：超出截断加「…」（截断点在围栏内补闭栏；耗时键随视图对齐），仅影响卡片视图，状态缓冲保留全文 |
| 新增 | 面板独立体积预算 | 一轮一卡后面板随整轮增长 | `_PANEL_BYTE_BUDGET = 8_000`（面板元素序列化口径）：超出从最旧行裁剪 +「⚡ 前 N 项已省略」提示（与既有元素/字节裁剪同一机制）；流式更新、建卡、定稿面板重建三处同口径。27KB 整卡守卫（`_enforce_card_byte_budget`）与 200 组件守卫保留，续卡切分目标 27,000 与之同线 |
| 调整 | 回合存活期的静默封口阈值 | 一张卡要撑过整轮所有工具；上下文压缩/长工具 300s+ 静默有生产实证（11-08 16:05），按孤儿卡 300s 封口会让后续段重新开卡 | 卡所属宿主回合仍在进行（起点钩子已到、终点未到）时，看门狗与 GC 的静默阈值放宽到 `_TURN_OPEN_IDLE_CAP_SEC = 1800`；终点钩子丢失时仍以此上限最终收口。非回合卡阈值不变 |
| 修复 | 长任务心跳覆盖正文 | 宿主心跳（`run_turn._run_agent_notify_long_running`，默认 180s）首条 send 并入面板时拿到卡片消息 id，之后按该 id `edit_message` 原地更新——旧实现把它当正文快照，正文被替换成「⏳ Working — N min」 | `handle_edit` 识别通知文本（`classify._is_notice_text`）→ 原地更新面板心跳行，正文不动（新旧语义均生效） |
| 保留 | 兜底与既有语义 | — | 看门狗/GC/孤卡/停机封口不变；`_renew_stream_if_due` 540s 主动续期在 >20 分钟长回合内持续生效（假时钟测试覆盖）；clarify 暂停/续流（v2.0.26）同卡成立（edit 通道：新段到达即解除暂停、移除暂停行）；native `handle_stream_frame` 路径未改；cron / 通知 / 回合外 oneshot（`_send_oneshot_card`）不变 |
| 发现 | `md._fence_balanced` 不识别正文中段的围栏 | `_RE_FENCE_LINE` 未开 `re.MULTILINE`，只匹配串首围栏，`_split_long_text` 的围栏切点校验实际不生效 | 本版未改既有函数（避免改变 cron/oneshot 分块）；续卡切分使用第 2 轮新增的独立围栏/表格识别（`_md_line_flags` / `_md_safe_cuts`） |
| 版本 | — | — | `plugin.yaml` / `pyproject.toml`：2.2.0 |
| 验证（第 1 轮） | — | — | 新增 `tests/test_v220_single_card_turn.py`（25 例：多段一卡/运行中正文/CH_FINAL 与仅流式两条终点路径/短段 notify 首发/旧语义保持/取消与失败兜底正文/插话与新回合（含适配器层分流判据与钩子调用顺序）/行限长/面板预算/续卡体积与拼接完整/代码块不切/溢出切分拼接/溢出切分+续卡/假时钟续期/clarify 同卡/cron oneshot/回合存活静默不误封/心跳 edit 不覆盖正文/看门狗收口）；全量 1079 passed，失败仅为任务书列明的 4 个既有用例 |

### v2.2.0 第 2 轮（Codex 第 1 轮审计意见修复）

| # | 审计意见 | 修复 |
|---|---|---|
| 1 | 排队 follow-up 的最终回复被已封卡短路吞掉 | 真实顺序：`run_turn:1724/1750` 先包夹 follow-up B 的起点/终点钩子，外层 `base.py:4394` 才 `_send_final_text(event=A)`（reply_to = A 锚点）。`_on_final_send` 对已封卡改走 `_late_final`：与本卡/本回合链近期封卡正文同文 → 幂等成功；回合链仍在进行（A 未到终点）且内容不同 → `_rewrite_sealed_body` 重开流式把正文写进 B 卡再关流式（页脚不动，原作正文的说明行放回面板）；B 未产卡 → 另起卡并引用 B；更新失败/放不下/回合已全部结束 → 返回 None 交原生发送，**绝不在未展示时返回成功** |
| 2 | 同群并发会话串卡、串话题 | 会话分道：绑定键 = 宿主 `_event_session_key(event)`（含 `group_sessions_per_user` / `thread_sessions_per_user` 配置，与宿主会话划分同一事实源）。composer 以「槽位」承载每个会话：唯一/首个会话槽位 = chat_id（私聊/单会话群与第 1 轮逐字一致），并发会话槽位 = chat_id + `\x1f` + session key；飞书 API 经 `_real_chat` 还原。出站帧定位：edit 按卡片消息 id；send 按显式锚点（卡片消息 id / 入站消息 id → 会话，adapter 入站时 `note_inbound` 登记；adapter 的「最近入站锚」回退不作归属证据）→ 唯一进行中会话 → 话题唯一匹配；仍无法确定 → 回落原生，绝不写进另一会话的卡。回合起点只封本会话槽位的旧卡 |
| 3 | 续卡前序卡写入失败仍推进偏移 | `_roll_continuation` 提交顺序改为：① 前序卡正文写到切点并确认成功 → ② 建并投递续卡 → ③ 才提交偏移/切状态 → ④ 前序卡收口（装饰）。①② 失败即上抛、偏移不动、全文保留，帧路径回落原生（降级收口后仅当本帧内容确已落卡才报成功），回合终点路径经原生通道补发全文 |
| 4 | 29,000 字节硬阈值可被绕过 | 删除固定 `_CONT_FOOTER_RESERVE_BYTES`；`_card_bytes` 按实际页脚（`finalize.footer_bytes`，当前配置与模型名实测）与定稿面板（`finalize.build_final_panel`，与 `_reseal_panel` 同一构造）测量：流式期上传 ≤ 27,000、定稿后整卡 ≤ 29,000（余量 `_CARD_FIT_MARGIN_BYTES = 256`）。全量/增量上传前都经 `_ensure_body_fits`；无安全切点或达 `_MAX_CONT_ROLLS` → `_CardOverflow`：卡上只落限长预览（`body_overflow` 说明行），全文保留并原生投递（composer 新增 `native_sender`，adapter 注入内置飞书 `send`） |
| 5 | 中间说明永久留在续卡链 | 宿主回合进行中正文用途未定：超限只上传限长预览（`body_preview` 说明行，状态保留全文），不切续卡；回合终点确认是结论（`_finalize` → `commit=True`）才提交续卡链。未接钩子的旧语义仍即时切续卡 |
| 6 | 续卡切分破坏 Markdown 与原始换行 | `split_markdown_for_budget` 重写：逐行状态机识别 ``` / `~~~` 围栏（闭栏同字符且长度 ≥ 开栏、无 info）与表格行（含分隔行与无前导竖线的表头/数据行）；切点只在行首、`head + rest == 原文`；找不到安全切点返回 `("", text)` 交降级路径，不再退回围栏/表格内硬切。续卡正文不再剥前导换行（前序各卡原文 `cont_parts` + 本卡原文 == 逻辑全文） |
| 7 | 插话误记排队/被丢弃的消息 | 废弃「未进待处理槽即插话」。只认宿主明确接纳证据：redirect = 运行中回合开场事件 `reply_anchor_override` 由非本锚变为本消息锚；steer = agent 的 steer 注入缓冲（`_pending_steer`）在本次分流前后以前缀方式增长、且新增部分的宿主 origin JSON 精确含 `"message_id": "<本消息 id>"`（新增部分有 origin 时不看正文，防并发 steer 的另一条消息正文包含本条短文本；仅无 origin 的旧宿主才认正文全等）（不用 `_turn_user_intervened`：`interrupt()` 也会置该旗标，而 interrupt 模式的消息去下一回合）。同时复核同一宿主会话、同一运行中回合（turn/agent/开场事件同对象、运行事件 id 未变、composer 活跃卡回合锚一致），且待处理槽为空、本消息不在持久 FIFO。宿主表面缺失/防抖延后分流/授权拒绝/控制回复 → 不记（宁可漏记） |
| 8 | 独立段落被误判为续段 | 流式预览新消息（非终值帧）即使以前段原文开头也按新段处理（前段入面板）；仅同文重投或终值帧（notify）全量延续才整体替换。溢出续段判据：显式（新消息以本卡消息 id 为锚，宿主 `_split_first_send`）或「前段后无任何面板活动 + 前段 ≥ 3,000 字 + `_OVERFLOW_TAIL_WINDOW_SEC`（2.0s）内到达」——关闭进度输出时工具前长说明不再拼进结论 |
| 9 | 新回合未引用新消息；兜底封卡留空正文 | 钩子模式下新回合首帧经 CH_FINAL 建卡时引用回合起点锚点；看门狗、GC 孤卡、停机收口与回合终点复用同一非空正文规则（`_fallback_body`） |

新常量：`_LANE_SEP`、`_ANCHOR_SESSIONS_MAX = 512`、`_OVERFLOW_TAIL_WINDOW_SEC = 2.0`、`_RECENT_BODIES_MAX = 8`、`_CARD_FIT_MARGIN_BYTES = 256`；删除 `_CONT_FOOTER_RESERVE_BYTES`。新 i18n：`body_preview`、`body_overflow`。

验证（第 2 轮）：`tests/test_v220_single_card_turn.py` 共 49 例（新增 24 例覆盖 #1–#9，录制客户端改为每次变更后实测 29,000 字节并支持故障注入）；全量测试失败仅为任务书列明的 4 个既有用例。

**已知局限**

1. 插话识别依赖宿主私有表面（`gateway_runner._peek_session_state`、`agent._pending_steer`、`reply_anchor_override`）；文本防抖（busy text queue 模式）延后分流、agent 在分流返回前已取走 steer 缓冲（竞态）、宿主开启 `privacy.redact_pii`（origin 里的 id 被散列）都不记行（宁可漏记）。
2. 同群并发会话中既无锚点也无话题的出站帧（如按用户分会话、非话题群里的工具进度气泡）回落原生文本气泡，不进任何卡片面板。
3. 迟到终值改写原卡依赖「关流式后再重开流式」的 CardKit 能力（本地无法真机验证）；重开或写入失败即交原生发送（不丢内容，但会多出一条消息）。整轮全部结束后才到达的不同终值同样交原生发送。
4. 溢出续段的时序判据（2.0s 窗口）是启发式：工具执行 + 模型首 token 若极快（<2s）且前段 ≥3,000 字、期间无任何面板活动，仍可能把工具前长说明拼进结论。
5. 宿主回合进行中超过单卡上限的正文先只显示预览，回合结束后才展开为续卡链（避免把中间说明封进续卡）。
6. 段尾 finalize 后、终点钩子前的短窗口内，卡仍显示流式态（spinner）；终点钩子丢失时由看门狗在 `_TURN_OPEN_IDLE_CAP_SEC`（1800s）静默后收口。
7. 宿主 `display.cleanup_progress: true`（默认 false）时，心跳消息 id 即卡片消息 id，回合后清理会删除卡片（既有行为，本版未改）。
8. 会话分道表 / 话题表 / 迟到终值去重表按「群 × 会话」增长（与既有 `_states` 同量级，`clear()` 清空，未单独设上限）；降级收口的「本帧是否已落卡」判定只剥宿主默认光标 ` ▉`，自定义光标时会判为未落而补发原生消息（可能重复，不会丢）。

### v2.2.0 第 3 轮（Codex 第 2 轮审计意见 A / B）

| # | 审计意见 | 修复 |
|---|---|---|
| A | 慢卡片写入可截掉长回复前半段；关闭进度时快速工具后的独立段可能被拼接 | **删除时间窗启发式**（`_OVERFLOW_TAIL_WINDOW_SEC` 与 `last_body_at` 移除）。宿主 `_seal_overflow_heads` 的封前段 edit（`finalize=True, is_turn_final=False`，`is_turn_final` 不下发适配器）与余下正文 `_first_send`（`reply_to` = 回合锚）在适配器层与「工具边界段尾 + 新段」同形，无可观察标记；唯一显式信号是 `_split_first_send` 的链式前段以上一段消息 id 为 `reply_to`（stream_consumer.py:869-884）——只有它在运行中拼接。归属不明一律按新段（前段入面板），并记入归属不明链（前段后无明确段边界——只有工具行与 clarify 算边界，💬 中继/心跳/插话不算，慢写入期间排队落卡的这些帧不再断链——且前段 ≥ `_OVERFLOW_HEAD_MIN_CHARS`：飞书 `message_len_fn = len`，宿主切点 ≥ `cp_budget//2` ≈ 3,950 码点，stream_consumer.py:952-956）。回合终点（`_seal_turn`；看门狗/GC 孤卡/停机/收口降级经 `_seal_live_card(fill_empty=True)`）先 `_rejoin_overflow_heads`：链上前段 + 正文合计 ≥ `_OVERFLOW_MIN_TOTAL_CHARS`（6,000；宿主仅在前段 + 余下 > safe_limit ≈ 7,898 时切分，stream_consumer.py:686/948）才回拼——正文 = 链上前段 + 当前正文（与显式续段同一 `\n` 拼接），相应说明行移出面板；正文已以链首前段开头（宿主权威全文整体替换）则不重复。两条长度下限都是宿主不变量：不满足即确定是独立段（关闭进度时的工具前说明不拼进结论）。宿主对拆分投递按 `_stream_ledger` 全文记账并跳过终值重投（stream_consumer.py:342-348），回拼保证卡上最终正文为全文；超单卡上限照常提交续卡链或原生补发全文 |
| B | 排队 follow-up 的终值被跨回合去重吞掉 | 适配器覆写 `send_final_ledgered`：投递期间以 contextvar `HOST_FINAL_TURN_ID` 携带宿主回合身份（`event.ledger_message_id`——排队链终端入站消息 id，run_turn.py:222——否则 `event.message_id`）。`_recent_bodies` 改记 `(回合锚, 正文)`；`_late_final` 只对**同一回合**（身份 == 卡的回合锚）已确认展示的正文去重，跨回合同文一律不去重：A 已展示「收到」、B 卡封着说明时，B 的「收到」重开 B 卡写入。身份明确属于另一回合 → 原生投递；身份未知（非 ledger 投递）时仅当卡回合锚 == 终值引用锚才视为同回合；未接回合钩子的旧语义不变 |

新常量：`_OVERFLOW_MIN_TOTAL_CHARS = 6000`、`HOST_FINAL_TURN_ID`（contextvar）；删除 `_OVERFLOW_TAIL_WINDOW_SEC`、`CardTurnState.last_body_at`，新增 `CardTurnState.amb_heads`。

调整的第 2 轮用例：`test_long_commentary_then_gap_not_concatenated` 删去 `last_body_at` 时间注入（断言不变，现由合计长度下限保证）；`test_chained_overflow_head_concatenates` 删去 `last_body_at` 调整；`test_late_final_updates_followup_card` 末尾重投改为携带 B 的回合身份（真实宿主经 `send_final_ledgered`）。

验证（第 3 轮）：`tests/test_v220_single_card_turn.py` 共 55 例（新增 6 例：慢写入后尾段 → 全文、慢写入期间心跳/💬 中继插入仍全文、关闭进度快速工具独立段不拼接、看门狗收口回拼、经适配器覆写的跨回合同文写入 B 卡 + 同回合重投去重、同文仅同回合去重）；全量失败仅为既有 4 项。

**已知局限（第 3 轮）**：取代第 2 轮局限 4——关闭进度输出时，≥3,000 字的工具前说明与随后结论合计 ≥6,000 字（且其间无工具行）会在回合终点拼接（全文完整、不丢，但说明进入正文）；宿主在同一 tick 内封前段并发尾段（stream_consumer.py:592-661），其间落卡的当前工具行意味着被切分的是工具前说明（结论是之后完整到达的新段，不受影响）；唯一残余是更早工具的进度行迟到、恰好落在**最终回答**的封前段与尾段之间——此时链断开，正文仅余后段（前段在面板）；宿主切点受未定型（脱敏保留）文本钳制 `min(split_at, settled)` 时前段可能短于下限而不回拼；忙时改道（`reply_anchor_override`）回合的 ledger 身份与卡回合锚不同，迟到终值走原生投递（可能多一条消息，不丢）。

## v2.1.0（2026-12-09；Hermes Agent 1.0.0 适配）

> 背景：Hermes 自 v0.23.6 起把飞书移出核心，改为官方 `feishu` 插件（1.0.0 catalog 固定 sha `e4bebe24`）；1.0.0 中 `plugins.platforms.feishu.adapter` 等旧内置路径已不存在，v2.0.36 的 `register()` 会因找不到基类抛 RuntimeError，`feishu-streaming` 整体失效。本版对照 Hermes 1.0.0 源码、官方飞书插件源码与 v0.23.5 旧内置适配器逐项核对后做最小适配。

| 类型 | 问题/功能 | 原因 | 修复/说明 |
|---|---|---|---|
| 适配 | 基类解析：官方插件优先、旧内置兜底 | 1.0.0 加载器把官方插件导入为 `hermes_plugins.feishu`（其他 profile 为 `hermes_plugins.feishu__home_<digest>`，见 `hermes_cli/plugins_loader.py` `_directory_module_name`） | `_import_builtin()` 先从 `sys.modules` 复用**已加载**的官方包（`importlib.import_module(<pkg>.adapter)`，绝不二次 `spec_from_file_location`，避免第二份类身份与 lark WS 状态）；多个候选按“当前 profile 后缀（`sha256(hermes_home_key())[:12]`）→ 裸名 → 字母序”选择并记 INFO 日志；再回退旧 `_BUILTIN_CANDIDATES`（兼容 ≤0.23.5）。全部失败时报错写明“安装并启用官方 `feishu` 插件、保持 `platforms.feishu.enabled: false`” |
| 适配 | 官方插件依赖声明 | 需保证官方插件先于本插件 import + `register()` | `plugin.yaml` 新增 `requires_plugins: [{id: feishu}]`（不写 `version_range`，旧 Hermes 不误判；1.0.0/0.23.5 均只影响加载顺序、缺失仅警告）；`requires_hermes` 维持 `>=0.23`；description 补充 1.0.0 前置条件 |
| 适配 | `register()` 运行时自检 | `requires_plugins` 不阻止加载 | `ctx.has_plugin("feishu")` 为 False 且旧内置也不可导入 → 抛带安装指引的 RuntimeError；ctx 无 `has_plugin`（旧 Hermes）时跳过探测。基类来自官方插件时只读检查 `platforms.feishu`：显式 `enabled: true`，或未显式关闭且 `extra.app_id` / `FEISHU_APP_ID`+`FEISHU_APP_SECRET` 齐全（官方 `env_enablement_fn` 会自动启用）→ 记 WARNING 提示重复连接；**不改写任何配置** |
| 适配 | 导入期绑定的兜底重建 | 导入期官方插件若尚未加载（加载顺序被打乱等边缘场景）只能在 `register()` 时重建类；旧重建借用方法函数，`__class__` cell 仍指向旧类，实例化即 `super()` TypeError | 重建时克隆所有带 `__class__` cell 的方法（含 staticmethod/classmethod/property），cell 改指新类；旧类对象不被改写。子进程测试覆盖“占位基类导入 → register 时官方已在 → 实例化与零参 `super()` 正确” |
| 修复 | 多 profile 基类绑定错位 | 导入期只缓存首次解析到的官方 `FeishuAdapter`；导入时仅有 profile A 的 `hermes_plugins.feishu`、之后 profile B 的 `__home_<digest>` 包才加载时，B 的 `register()` 仍拿到 A 的类与门面函数 | `register(ctx)` 按当前 profile（`ctx._manager.scope_key` + 加载器 `_BARE_MODULE_SCOPE`，回退本插件模块名后缀）重新解析官方基类；与当前绑定不同则按基类重建/复用子类（零参 `super()` 身份正确），并同步 `adapter_factory`、门面函数、独立发送器与根包导出的 `FeishuStreamingAdapter`；各 profile 互不覆盖。单 profile 全程 no-op，行为与日志不变 |
| 适配 | 表单卡提交校验 | 0.23.5 与 1.0.0 官方插件的 `FeishuAdapter` 均已无 `_validate_card_action` 实例方法，校验搬到模块函数 `cards.validate_card_action(adapter, *, event, state, label, ident)`（官方 `feishu/cards/authz.py:62`，由 `adapter.py:95` 再导出）；多选/开放题表单提交会 AttributeError | 有旧方法就调用方法，否则调用基类门面模块的 `validate_card_action(self, ...)`，返回值语义不变 |
| 适配 | clarify gateway 迁移 | 1.0.0 把 `tools.clarify_gateway` 搬到 `approval.clarify_gateway`（旧路径为自动生成的转发 shim） | 新增 `compat.clarify_gateway_module()`：优先 `approval.clarify_gateway`、回退 `tools.clarify_gateway`；`plugin/adapter.py`、`plugin/clarify.py` 全部经兼容层取用 |
| 适配 | 安装提示 | 1.0.0 官方插件的 `check_feishu_requirements` 只报告不安装 | `install_hint` 同时给出 `hermes setup`（≤0.23.5）与 `hermes plugins install feishu`（≥0.23.6） |
| 修复 | 表单卡（多选/开放题）超时收口 `NameError` | `plugin/adapter.py` 缺模块级 `import json`，`retire_clarify_card` 的表单路径 `json.dumps` 抛 NameError | 补模块级 `import json`（删除方法内局部导入） |
| 修复 | 单选按钮卡超时永不收口 | `retire_clarify_card` 先 `pop` 状态再委托 `super()`，基类拿到空状态直接返回 | 先只读判断 `form_kind`：单选卡状态原样交基类；只有 multi/text 表单才由插件 pop 并 patch 成 2.0 结算卡 |
| 测试 | 本地 fork 有意差异固化 | `test_r1_unwrapped_content` 仍断言上游的 “Cronjob” 兜底标题 | 以本地行为为准：wrap_response=off（无包装头）的 cron 投递**不加**兜底标题，正文即原文；测试固定“查无此任务”避免读取运行环境中的真实 cron 任务。产品代码未改 |
| 工具 | 冒烟/探针脚本写死旧路径 | `scripts/compat_probe.py`、`scripts/smoke_v2.py` 只认 `plugins.platforms.feishu.adapter` | 两者新增 `--feishu-plugin-dir`：按 1.0.0 加载器方式加载官方插件后复用插件同一解析函数，旧路径兜底保留；新增 `scripts/v1_load_smoke.py`（真实 1.0.0 源码 + 官方插件加载冒烟，`HERMES_HOME` 指向临时目录） |
| 版本 | — | — | `plugin.yaml: version 2.1.0`（运行时来源；`pyproject.toml` 显式 `version = "2.1.0"`、`__version__` 读取 plugin.yaml，测试断言三者一致） |
| 验证 | — | — | 新增 `tests/test_hermes_v1_compat.py`（stub 覆盖官方包选择/旧路径兜底/全缺失报错/`PlatformEntry` 字段 ⊆ v1.0.0（ast 解析源码）/manifest/clarify 导入迁移/重复连接判定 + 3 个子进程类绑定用例）与 `tests/test_v210_retire_clarify.py`；全量 1055 passed、0 failed；`scripts/v1_load_smoke.py` 在 Hermes 1.0.0 源码 + 官方插件下 SMOKE OK（导入期即绑定官方 `FeishuAdapter`、kwargs ⊆ `PlatformEntry`、无凭据实例化成功） |

**迁移说明（升级到 Hermes ≥0.23.6 / 1.0.0）**

1. 确认官方 `feishu` 插件已安装并启用：`hermes plugins show feishu`；没有则 `hermes plugins install feishu` → `hermes plugins enable feishu`。left-core 迁移只在“内置飞书仍在使用”时自动安装它——已设 `platforms.feishu.enabled: false` 的部署很可能被判为未使用而**不会**自动安装，需要手动执行。
2. 保持 `platforms.feishu.enabled: false`：官方插件只为本插件提供基类，打开它会与 `feishu-streaming` 用同一应用重复连接（双回复）。1.0.0 下显式 `false` 优先于 `.env` 凭据的自动启用（启动时可能出现一条“explicitly disabled … credentials present”的提示，属预期）。
3. 平台名 `feishu-streaming`、配置键（`platforms.feishu-streaming`、`feishu_streaming`、`FEISHU_*`）、cron `deliver=feishu-streaming` 与卡片行为均不变；无需改配置。
4. `plugins.isolation` 保持默认 `in_process`（`host` 模式下平台适配器不可加载）。

## v2.0.36（2026-11-19；本地 fork 合并 2026-12-09）

| 类型 | 问题/功能 | 原因 | 修复/说明 |
|---|---|---|---|
| 修复 | 澄清卡只支持单选，多选与开放题没有交互控件 | 内置 Clarify 卡的 `send_clarify` 只渲染“一题一排按钮”，开放题按纯文本发送，用户无法在飞书里完成多选或填写开放回答 | 多选改用官方 CardKit 2.0 `form` + `multi_select_static`，开放题用 `form` + `input`，提交回调从 `event.action.form_value` 读取；多选索引映射回原始选项标签，回传给 Hermes 的仍是多选 JSON 数组格式 |
| 修复 | 表单卡提交/超时被飞书拒绝，报 `200830` | 飞书错误码 200830：JSON 2.0 卡片不能被更新为 JSON 1.0 卡片；表单卡是 2.0，但结算与收口复用了内置 1.0 结算卡 | 表单卡的提交确认卡、过期卡与超时收口卡全部改为 schema 2.0，并单独覆盖表单卡的 `retire_clarify_card`；按钮式单选卡继续走内置路径 |
| 修复 | 澄清前的说明文字单独发成一条原生文本 | Hermes 的 `clarify_context_callback` 单独下发“问题前的说明”，此时还没有活跃回合卡，插件按普通 commentary 原生发送，用户看到“先一条文本、再一张交互卡” | 识别“无活跃卡 + 无回合锚 + `_interim_send` 的对话性说明”，在卡片建立前不再单独出文本；带锚的正常 commentary 仍走面板/early-create |
| 优化 | 模型一次提交多题 Clarify 时，用户只看到第一题 | Hermes core 逐题调用 `send_clarify`，后续题目按顺序等待；多题会串成多张卡，而无 `choices` 的多选题实际是开放题 | 平台注册时声明 `platform_hint`：本平台一次 Clarify 只问一个问题，`multi_select=true` 必须同时给出 `choices`；多题行为在 README/SKILL/API 中写明 |
| 架构 | 插件直接散落导入 Hermes 私有模块 | `gateway.run._resolve_gateway_model`、`gateway.session.build_session_key`、`gateway.platform_env.EnvCred`、`agent.async_utils.safe_schedule_threadsafe` 等私有接口散在业务代码里，Hermes 升级后排查面过大 | 新增 `compat/hermes_api.py` 集中承载这些私有调用，业务代码只经兼容层取用，升级时只需检查一个文件 |
| 文档 | 开发路径与多 profile 规则缺失 | 文档未说明如何定位当前 profile 目录，也未提示多 profile 同名插件副本不可直接覆盖 | README/SKILL/API 补充：路径一律以 `hermes config path` 为准，多 profile 副本先逐份审计再同步；测试统一使用仓库本地 `.venv`，避免受 Hermes 托管 Python 影响 |
| 验收 | 上述修复需要真实飞书证据 | mock 不能证明卡片渲染、提交回调与引用关系 | 真机确认：单选按钮卡、多选下拉表单卡、开放题输入表单卡提交均正常，无 `200830`；`pytest tests/` 969 passed；`hermes plugins validate` Passed |

> 审计方法：以真实飞书会话（单选 / 多选 / 开放题三类澄清卡）与飞书 API 消息查询为准，按“飞书官方文档 → Hermes 0.23.2 源码 → 插件实现 → 生产日志”四方交叉核对；错误码语义取飞书官方《卡片回传交互回调》错误码表；每项修复先写失败测试再实现。
>
> 已知限制：表单组件需飞书客户端 7.20 及以上（CardKit 2.0 基础要求），低版本客户端会显示升级提示；一次 Clarify 仍只渲染一个题目，多题由 Hermes 串行成多张卡；「服务端已应用、响应丢失」类故障注入与慢网络停机 seal 仍属后续验收范围。

### 本地补丁（fork 维护）：话题模式群回复留在话题内（2026-12-03）

> 本小节为本地 fork 维护的补丁，非上游内容；随上游 v2.0.36 合并保留。

> 取证：飞书「话题模式」群里用户在话题（`thread_id=omt_...`）内发消息，插件每张卡（流式回合卡 / 一次性定稿卡 / clarify 卡）都在群里另起新话题。根因：插件全部回复走 `ReplyMessageRequestBody` 从不设 `reply_in_thread`；reply 失败的直发兜底用 `receive_id_type=chat_id`；hermes 本体只对平台名恰为 `feishu` 的事件补话题元数据，本插件拿不到。参考内置飞书 `adapter._send_raw_message` 话题分支对齐。

| 类型 | 变更 |
|------|------|
| 修复 | **话题模式群回复卡片留在原话题内**：入站 `_handle_message_with_guards` 按「消息 ID → 话题 ID（仅 `omt_`）」记录（按消息而非 chat 建键，同群多话题并发不串话题；容量上限淘汰同 `_inbound_anchor`）。出站按锚点所属话题：reply 带 `reply_in_thread=True`，reply 失败直发兜底改投 `receive_id=thread_id, receive_id_type="thread_id"`（内容永不丢红线不变） |
| 修复 | 接线覆盖全部回复/兜底位：`FrameComposer` 新增可选 `thread_resolver`（adapter 注入 `_thread_for_anchor`）供 `_create_card`；`_send_oneshot_card` 的 reply_anchor 分支 + 直发兜底（metadata `thread_id` 为 `omt_` 也视为话题；`om_` root 消息续投分支保持原语义）；`clarify.send_clarify_card`；生产 clarify 选项卡走内置 `_send_interactive_card`（仅凭 metadata.thread_id 决定话题），`send_clarify` 在话题已知时补 `thread_id`/`reply_to_message_id`（开放式 clarify 经本插件 `send()` 已按锚解析，不注入） |
| 接口 | `FeishuClient.reply_card / reply_text / reply_card_by_id` 新增关键字参数 `reply_in_thread=False`；`send_card_to_chat / send_card_by_id_to_chat / send_text_to_chat` 新增 `thread_id=None`（仅 `omt_` 生效）。默认值下请求体与旧版逐字节一致 |
| 修复 | 审计补缺三处：composer 无锚流式/进度首帧透传 metadata 显式 `omt_` `thread_id` 建卡直投话题（优先级：锚点所属话题 > metadata `omt_`）；`send_clarify_card` reply 失败记日志后直发同一张卡（话题已解析则投话题），直发消息 ID 同样记入 clarify 状态；`send_clarify` 先按显式锚解析话题，已知时覆盖 metadata 中冲突的 `omt_`（同群双话题不串），`om_` 形 `thread_id`（cron root 语义）原样保留，锚话题未知时保留原值（不回退最近入站锚）；测试增至 57 例 |
| 已知 | 话题映射仅存插件内存，网关重启后首条回复可能仍按旧行为（用户下一条消息即重新记录），可接受 |
| 版本 | `plugin.yaml: version 2.0.36` |
| 验证 | 新增 `tests/test_v236_topic_thread_reply.py` 46 例（入站记录/同群双话题/淘汰、client 请求体、engine/oneshot/clarify 话题与非话题回归）；全量 898 passed，5 failed 均为既有基线失败 |
| 合并 | 与上游 v2.0.36 合并整合：composer `_create_card` 话题 reply/直发与上游「reply 结果未知不盲目直发、直发异常 `retryable=False`」语义叠加；oneshot `_send_oneshot_card` 同理；上游新增建卡位（commentary early-create、纯文本回合 final turn 卡）同样透传话题（纯文本回合 final 维持上游直发语义，仅话题已知时改投话题）；上游 Clarify 多选/开放题表单卡同经 `_clarify_topic_metadata` 补齐话题元数据；上游「仅确定性锚点错误才直发」后，`test_v236_topic_thread_reply.py` 的 reply 失败模拟改抛 `FeishuAPIError(code=1000023)`，并新增 3 例覆盖上述整合点（共 60 例）。合并后全量 1028 passed，1 failed 为既有基线 `test_v214_oneshot_cards::test_r1_unwrapped_content`（本地 cron wrap_response=off 不强补 "Cronjob" 标题补丁的有意差异） |

---

## v2.0.35（2026-11-12）

| 类型 | 问题/功能 | 原因 | 修复/说明 |
|---|---|---|---|
| 安全 | E2E 仅凭凭证存在就切到真实飞书 | 普通回归或 compat probe 可能误发连通性文本和卡片 | pytest E2E、独立场景脚本与兼容探针统一默认 mock；只有精确 `FEISHU_E2E_REAL=1` 且 APP_ID/SECRET/CHAT_ID 齐全才允许 real，其他取值一律不授权 |
| 修复 | 配置路径、缓存和凭证读取未完整遵循 profile 作用域 | 写死 home 或裸读进程环境可能落到默认 profile，命名 profile 间出现配置/凭证串用 | 使用官方 `get_hermes_home()` / `hermes_home_key()` 与 scoped secret；配置缓存按 profile 隔离，standalone/最小环境保留本地兼容回退 |
| 架构 | 注册期自动注入或迁移配置 | 插件启用不应隐式改写用户配置，旧文档的“零注入”与实际行为不一致 | `register()` 只做依赖检查和平台注册；可选 `feishu_streaming` 由用户显式配置，V1 migration/cleanup 仅经显式入口执行 |
| 功能 | `.env` 凭证不能完整驱动自定义平台，standalone 发送绕过卡片层 | 自定义平台未声明内置同款的 env 桥接，standalone 直接使用内置发送会退化为纯文本 | 注册官方 `EnvCred` / env-enable、授权字段与 home channel；standalone sender 构造 `FeishuStreamingAdapter`，返回 `feishu-streaming` 平台身份并复用卡片出站 |
| 修复 | 定稿重试可能重复页脚，关流失败后无法只补关流 | 非幂等 `add_elements` 在“服务端已应用、响应丢失/sequence 冲突”时不能盲目重放；官方 `partial_update_element` 禁止携带 `tag`（300312） | 页脚带稳定 element ID 并记录 add 已尝试；后续只定点更新，`partial_element` 剔除 `tag`，只有明确元素不存在才重新 add；重复 finalize 与 watchdog 按缺失阶段补页脚或 close_streaming |
| 修复 | 降级卡已成功写入全文并关流，原生链路仍可能再次投递 | 调用方只收到笼统失败，无法区分“内容已安全落卡”和“需要原生重发” | send/edit/native 在 degraded seal 成功后返回已消费成功；真正未完成时才回退，避免双份正文 |
| 修复 | reply/直发响应结果未知时直接再发一张卡或触发自动重试 | 首次投递可能已在服务端生效，盲目直发、Hermes 自动重试或原生回退都会制造重复消息 | 已确认锚点不可用才允许直发；reply/直发未知结果统一 `retryable=False`，不伪造成功，也不进入 Hermes/原生二次投递；降级正文落卡与关流成功分开判定 |
| 修复 | 中文/繁体后台通知被误当进度，commentary 无 reply_to 时被误归后台 | 通知模板覆盖不全，且把 reply_to 当作唯一对话性判据会随上游帧形状变化失效；任意插件 interim 又可能没有后续 finalize | 补齐精确后台模板；只有确认回合锚的 commentary 才可 early-create，未确认通知回原生；standalone 标记非回合投递，普通独立正文不再被宽吸收进面板 |
| 修复 | 本地 CLI 诊断和 smoke 参数错误仍可能返回成功 | 状态、凭证、依赖和写入失败没有统一反映到退出码，Windows 运行时解释器发现也不完整 | status/verify/doctor/cleanup 在缺凭证、缺 Hermes、写失败等情况下返回非零；补充 Windows/Linux 托管环境解释器发现，smoke 的 `--with-hermes` 强制显式路径 |
| 安全 | Gitee API 异常可能把 access token 打进日志 | 异常 URL 的 query 会包含原始或 URL 编码后的凭证 | 通知脚本在输出异常前同时脱敏原始与编码后的 token，日志仅保留 `<redacted>` |
| CI | 测试/兼容探针失败可能被流水线吞掉，发布目标与被测提交不一致 | 管道退出码、无结论输出和镜像顺序处理不严会把未验证代码当成已验证 | 记录真实 pytest/probe 退出码，只有明确 pass/fail 才推进对应状态；先检出并测试 Gitee tip 再镜像，已有 Release 的 target 必须匹配被测 SHA；远端认证改用一次性 header，不嵌入 URL；GitHub Actions 全部固定到完整 commit SHA |
| 优化 | watchdog 定时器与建卡前 pending 可能累积 | 短回合重复 arm、无客户端假成功和无限暂存会增加事件循环与内存压力 | 每 chat 单 watchdog 句柄并校验 card/turn，终态/清理路径统一取消；无客户端返回不可重试失败，pending 按合并语义去重并限制为最新 64 行 |
| 文档 | 安装、迁移、配置与排障文档仍含手工环境操作和过期契约 | 人类与 Agent 可能照文档写 secret 到 YAML、手工维护运行环境、使用危险进程/锁操作或误跑真实 E2E | 重写 README、SKILL、API；统一真实 Gitee URL 与官方 install/update/uninstall/config 命令，补齐 V1→V2、回滚、完整配置、mock/real 红线、故障排查及脱敏 Issue 模板 |
| 验收 | 合并修复不能只依赖子代理汇报 | A/B/C 并行实现后必须同一代码复核 | 全量 mock `946 passed`；`python scripts/smoke_v2.py` 13/13；实际 `hermes plugins validate` Passed（存量 private imports 与 dump_all_env 警告保留） |
| 真飞书 | mock 不能证明真实卡片渲染与 reply 关系 | 卡片行为、页脚定点更新和边界窗口需专用会话实写验证 | 经授权以 `FEISHU_E2E_REAL=1` 执行 connect/answer/full/reply/oneshot/progress/interim/burst/clarify/plain/native：`67/67` PASS（native 边界脚本等待后重跑，未算作插件失败）；另固定 ID 页脚二次 `partial_update_element` 真卡通过（card_id=7707223425866664892）。关键 `om_`：connect=om_x100b606c886608a…、answer=om_x100b606c881520a…、full=om_x100b606c89acb4a…、reply=om_x100b606c89218cb…、oneshot=om_x100b606c86f6b4b… |
| 修复 | 纯文本回合 `show_reasoning=true` 时推理暴露在卡正文、无折叠面板 | 无工具调用/无流式帧的回合在 final 前无活跃卡；adapter 将 `CH_FINAL + 无活跃卡` 一律走 oneshot final（`build_gateway_card`），而 reasoning 折叠只在回合卡 `_finalize` 路径生效 | 入站记录事件类型（message/command）；普通文本/媒体回合 final 无活跃卡时由 composer 建 turn 卡并 `_finalize`，推理进折叠面板；命令回复与无锚点回合外通知保持 oneshot。`_extract_reasoning_block` 补齐 `code/blockquote/subtext` 三种官方 reasoning_style |
| 修复 | 纯文本回合定稿补面板报 300314 `not find elementID` | 建卡时无 `status_lines`，卡上从未插入面板；`_reseal_panel` 无条件 `delete_elements(agent_process_panel)` | 按 `state.panel_on_card` 决定 delete/add：显式 `False` 只 add；字段缺失保持旧行为（兼容旧状态/测试桩） |
| 修复 | `compat_probe` S4 在 0.23.2+ 误报不兼容 | S4 清单混入插件自身 `FeishuClient` 方法（`send_stream_frame/cardkit_*/send_card_to_chat/reply_card_by_id`），并非内置 `FeishuAdapter` 基类表面 | S4 收敛为插件运行时真正依赖的基类 8 项；补契约测试锁定 |
| 修复 | 兼容探针 S5 在 hermes 源码环境跑全套时 2 个测试桩失败 | 测试桩固定 patch `_MissingBuiltin`，真实基类环境下打偏，真实 `send` 执行后缺 `_client` | 测试桩改为 patch `type(stub)` 的实际直接基类，两种环境同一语义 |
| 验收 | 纯文本回合修复的回归与真飞书定向验证 | mock 不能证明折叠面板真实落卡 | `pytest tests/` 956 passed；compat_probe S1-S5 PASS（S5 956 passed）；smoke 13/13；真飞书纯文本回合 final + reasoning 定向卡发送成功（`om_x100b608b32888480cf1a54f96d1da6e`） |

> 审计方法：以当前工作区代码/测试、Hermes 0.23.1 实际 CLI `--help`、内置 Feishu 的 `EnvCred`/注册实现及官方插件文档交叉核对；投递故障按“服务端已应用但响应未知”审查，文档中的命令、默认值和出站契约逐项回查实现。初审后另做独立规格/质量两轮审查，补测 Hermes 自动重试、原生回退、单次 final、非回合插件通知和 standalone 分类入口并逐项修复。11-15 生产日志（09:23 纯文本回合无 `card created`、09:28 工具回合有）+ 插件代码路径 + Hermes 0.23.2 `run_turn_persistence`/`platforms/base` 源码三方互证，补测纯文本回合 reasoning 折叠与 compat_probe S4/S5。
>
> 已知限制：已在专用会话完成主要真实飞书 E2E，但“服务端已应用、响应丢失”故障注入、慢网络停机 seal、全语言通知模板和当前网关内非 mock turn 仍属后续验收范围。mock 不能证明飞书客户端最终视觉与引用关系；内置适配器继承面仍受 Hermes 上游变更影响，失配时应明确报错而不是静默降级。V1 cleanup 依赖原 V1 代码仍在，缺失时须先恢复原代码与备份。
---

## v2.0.34（2026-11-10）

> 审计方法：用户三症状（2026-11-10 日志包 logs-v33 + hermes-agent@8b50838 源码 + 插件 v2.0.33 代码三方互证，原始帧形状逐字节取证，hermes locales 模板直接核验）→ 按用户裁决收敛修复面（第一原则不注册钩子）→ 实施。

| 类型 | 变更 |
|------|------|
| 修复 | **en locale 工具预览行全部失效（症状②，用户报 tool_search 未识别）**：`_TOOL_PREVIEW_RE` 分隔符类补 ASCII 半角冒号——hermes preview 模板 zh 全角 `：`（locales/zh.yaml:841）、en 半角 `:`（locales/en.yaml:864），bridge 工具（tool_search/tool_describe）无 curated 动词必走 preview 模板，en 环境（用户实际环境）此前全部切不出工具名 → 灰色通报行兑底（"Searching tools · session search past..." 未识别成 tool_search 标题+内容；agent.log:21570 生产实证）。配套 `tool_search` 补官方 search 图标（原落默认 code_outlined 语义不符） |
| 修复 | **网关停机/重启通知建流式卡永久跑马灯（症状③）**：`_NOTICE_RES` 补 gateway.shutdown.* 生命周期通知规则（en+zh，含 cron 中断通告，模板逐字节核验）——通知 `⚠️ Hermes is shutting down — …` 此前命中进度启发式（⚠️ emoji 开头 ≤300）→ 回合外 early-create 流式卡（面板标题误计「agent loop · 1 个工具」同源）→ 网关 ~1.1s 后进程退出、无 finalize → 永久跑马灯（agent.log:21619 card=7706182798772669698 全日志唯一命中，13 起 shutdown notification 全部无 finalized）。归入通知语义：活跃卡并入面板 / 无卡原生文本，永不建卡。进程退出兑底由 v2.0.33 FIX-1 disconnect→seal_all_on_shutdown 承担（plugin-check 回执实证事故时服务器跑 b0c38d0 未含该修复，升级 v2.0.33+ 即得） |
| 已知 | 症状①（Mem0 add 橙色不变绿、折叠面板无内容）按用户裁决主动不修：工具真实完成态（绿/红+耗时）与结果内容仅存在于钩子/结构化帧通道（gateway tool.complete / post_tool_call），本插件零钩子架构（用户裁决：第一原则不注册钩子）——hermes 文本流对 mem0 类工具只发 pending 行 `⚙️ mem0_add...`（route-trace 逐字节实证），结果 90 chars 从不入流（executor 完成日志 vs 卡 status_lines 恒 1 双证）。mem0 类工具行保持 pending 语义为最终行为 |
| 版本 | `plugin.yaml: version 2.0.34`；README 徽章 2.0.34 + tests 771→857（补上 v2.0.33 漏更的测试徽章）；SKILL checkout 示例同步 |
| 验证 | pytest 857 passed（830 基线 + 27 新回归：en/zh preview 行解析与假阳性护栏、生命周期通知 6 模板分类、tool_search 图标/标题、mem0 pending 现状锁定）；ruff 零新增（改动文件仅 3 项存量）；smoke 13/13 |

## v2.0.33（2026-11-09）

> 审计方法：三路并行深审（健壮性/时序竞态、性能、UX+官方语义）产出 16 项发现，逐项 file:line + 生产日志双证据；15 项实施、1 项主动暂缓（见「已知」）。全部改动带回归测试，其中 9 例对修复前代码验证为红（防回归实效）。

| 类型 | 变更 |
|------|------|
| 修复 | **网关停机弃卡（P1）**：适配器补 `disconnect()` 收口路径——先走内置断开再 `seal_all_on_shutdown()`，全部未定稿/暂停态卡（含 clarify 暂停卡）按 `_seal_live_card` 优雅关流式（5s 总预算、逐卡容错）。生产日志实证 3 起「卡创建后进程退出、永不定稿」跑马灯（agent.log:14228/14596/9749），重启后新进程注册表为空连看门狗都无法追踪——此前这类卡只能手动删 |
| 修复 | `_pause_expire` 吞 finalize 异常：异常体改走 `_degrade`+`_seal_degraded_card` 同帧路径（原 final 置位后远端卡永挂流式态且被看门狗豁免） |
| 修复 | 定稿后迟到 edit 撞 300309 误伤全通道：finalized 态的非定稿 edit 直接幂等成功返回（定稿 edit 已携全量文本，迟到帧按构造是重复帧） |
| 修复 | 旧卡 `_by_message` 键残留劫持活跃回合：`_create_card` 覆写前逐出旧键 + `delete_message` 身份校验（原删历史卡会把进行中回合的状态整个踢掉） |
| 修复 | `_gc` 逐出未定稿态先封卡再 pop（原 `card_ttl_sec < watchdog_idle_sec` 配置下确定性跑马灯） |
| 修复 | 看门狗重挂步长改用配置值（原 `call_later` 硬编码 300s，`watchdog_idle_sec` 只生效一半） |
| 优化 | **面板更新合并（P1）**：每聊天 0.2s trailing-edge 合并思考增长/interim/时长回填热路径（生产实证 499s 回合 ~70 次全量快照 ~1.3MB 上行 → 合并落定）；首面板懒插入保持即时；finalize/看门狗/收口前强制冲刷 |
| 优化 | 30KB 卡上限预算护栏：`cardkit_update` 前 27KB 体积预算，超限逐出最旧面板行（答案永不裁）；200860 分类为不可重试（原 3 连快重试白等） |
| 优化 | 进度行解析 memo（原每 patch 全量重解析 ×3）+ 答案归一化每吸收批一次（原每行 O(answer) 全量重扫，25KB 答案实测 6.05ms/帧） |
| 优化 | `_chat_locks` 增长面收敛（gc/forget 时空闲锁逐出——最后一个无上界增长面） |
| 优化 | 定稿尾字节相同答案跳过重传（`last_streamed_answer` 基线；推理前移自然失效）——收口关键路径少一次全量 RTT |
| 优化 | 流式路径 markdown 卫生：答案/面板接入 `optimize_markdown_style` + >20 表格降级（原仅 oneshot 生效，风格噪声逐帧放大上传体积），内容等值缓存零重复变换 |
| 修复 | 200 元素裁剪提示诚实化双语化：「⚡ 还有 N 项已折叠」→「⚡ 前 N 项已省略 / N earlier steps omitted」（内容是删除不是折叠，展开面板即可证伪）+ `_reseal_panel` 入 batch 前过元素上限（原可复超 200 → 300305 整批拒绝面板卡死） |
| 修复 | 面板标题/思考轮次标题 i18n 接线：en_us 用户不再看到「agent loop · 2 轮 · 3 个工具」混排（接线 rounds/tools_count 死键 + round_n 英文标签不再取而弃之）+ 空答案摘要双语 |
| 修复 | oneshot/cron 投递 reply 失效弃卡：`reply_card` 失败改直发群（镜像引擎生产实证「内容永不丢」路径）+ cron 分块上限 10 块双语截断标记（原无限分块必撞 200 元素/30KB 硬上限） |
| 版本 | `plugin.yaml: version 2.0.33`；README 徽章 2.0.33；SKILL checkout 示例同步 |
| 验证 | pytest 830 passed（761 基线 + 69 新回归）；ruff 零新增（净 −1）；smoke 16/16（脚本三处过期断言随修：硬编码版本 2.0.0/独立加载 hack 遇相对导入必炸/零 hook 架构）；CI 侧本轮先行修复（不入版本号）：飞书通知卡 200861 拒收（tag:action → lark_md 链接）、送达失败显红、布局分段化、测试树错位（详见 workflow 头注与 CI 提交） |
| 已知 | 审计#5（clarify 暂停卡跨回合合并判别）主动暂缓——「新消息 vs 澄清回答」判别器需真飞书 E2E 验证，误判会打断 v2.0.26 同卡续流特性；零生产事故，等 E2E 窗口 |

## v2.0.32（2026-11-09）

> 审计方法：压缩包最新代码（v2.0.31 未提交工作区）+ 服务器日志（agent.log 19377 行 / errors.log 6695 行）五轮审计（主链静态 → 时序竞态 → 性能 → 用户体验 → 官方语义核对），全部结论带命令级证据；飞书 2.0 参数以开放平台 cardkit 文档 + 历史真飞书探针（s96/s98/s146/s152）为准，无经验改动。

| 类型 | 变更 |
|------|------|
| 修复 | **200850 流式会话超时无自愈（P0-1 + P1-3 方案B，用户确认）**：官方 CardKit 流式会话寿命 ~10min，生产实证 11-07 两起（12:01 建卡 → 12:11:08 撞码，600s 整；15:08 建卡 → 15:18:35 同族）——长回合第 10 分钟整回合降级纯文本。双层主链修复：① 事后自愈：`call_with_seq_recovery` 捕获 200850 → `client.cardkit_reopen_streaming`（settings `streaming_mode:true`，官方恢复动作，R5 文档核对 + s98 跳号实证）→ 重发同内容；② 主动续期：会话龄 ≥540s 时下一帧更新前先重开（`engine._renew_stream_if_due`），防患于未然。长回合不再中断打字机 |
| 修复 | **降级后远端卡永久流式态（P0-2）**：`_degrade` 此前只置本端旗标，远端卡 streaming_mode 仍开、spinner 永挂直到用户手动删卡（11-07 两起 200850 事故的可见面）。现在降级瞬间 `_seal_degraded_card` 复用 `finalize_card` 优雅收口（answer 终值 + 页脚 + 关流式），与看门狗 seal 同语义；收口失败仅 debug（官方会话超时自愈为最终防线） |
| 修复 | **看门狗误封活跃回合（P1-1，用户确认阈值 300s）**：v2.0.21 硬编码 120s 在生产误封——11-08 16:05 铁证：回合存活、网关上下文压缩 300s+ 静默（16:00:33 压缩启动 → 16:05:01 封卡 → 16:05:33 日志「compression still streaming after 300s」）；11-07 12:19 同族。阈值提到 300s（5×429 冷却 60s 裕度、与压缩首个检查点同量级），新增配置键 `watchdog_idle_sec`（60~1800 钉制，默认 300） |
| 优化 | **长文分块切点策略（P2-3，用户确认）**：`_split_long_text` 切点升级「段落 > 标题行前 > 换行」三级优先，候选点同时过围栏闭合与表格完整双检查（表格从中间切，前后两半都渲染坏）；块大小维持 2400 生产验证值。cron/一次性长卡按小节边界断块，阅读不断层 |
| 优化 | 限频退避分道：99991400（接口频率限制）从 0.1/0.3/0.6 亚秒级改走 1.0/3.0/6.0 秒级退避——限频窗口内三连快重试只会继续撞墙然后放弃；流式更新官方 10 QPS/卡豁免，能撞限频的是 create/batch 突发 |
| 清理 | 入站锚/会话键缓存上限 256（超限淘汰最旧一半）——长命网关进程内无上界增长面收敛 |
| 版本 | `plugin.yaml: version 2.0.32`；README 徽章 2.0.30 → 2.0.32（补上 v2.0.31 漏更的发布三处同步） |
| 验证 | 全量 pytest 回归 + ruff（见发布说明）；200850 自愈/主动续期的真飞书 E2E 待服务器可用后补探针（预期：长回合 >10min 打字机不断流，日志出现 `streaming session renewed` 或 `200850 … reopen streaming`） |

## v2.0.31（2026-11-07，未独立发布——内容随 v2.0.32 入库）

| 类型 | 变更 |
|------|------|
| 行为变更 | 回退原生流式：`SUPPORTS_NATIVE_STREAMING=False`、`supports_native_streaming()`一律`False`，与内置飞书同款 edit-based 流——网关最终拼好的全量 `response`（含推理预影）才能进卡片收口，不再被原生快照吞掉 |
| 修复 | 推理搬运：`composer/_finalize` 从最终 `answer` 最前剥网关推理预影（中英文码块模板均识别），改写成`💬`思考行并入折叠面板，正文干净——与内置“定稿一次性补”的可见面一致，只是落点在面板而不是正文 |
| 修复 | 流式工具双贴：`_split_native_composite`尾把兜底清洗——分隔符存在即官方复合帧信号，尾行里有一条`_is_named_tool_line`或≥50% emoji首行就兜底拆，不再回滚整帧为正文污染答案区 |
| 修复 | 双贴第二根因（route-trace 18:08 实锤）：`🔧 Editing C:/...`等带全路径/长命令的工具行超启发式上限（300/600字）漏判 → 落原生散文本。回合内宽吸收：活跃卡期间无标记 plain 帧一律升格进面板（4000字兜底，notify/非对话通知仍豁免） |
| 修复 | 短回复卡片化：收`≥200`门槛内置“发啥收啥”——无活跃卡的 plain 定稿一律走一次性卡，`reply_to=om_锚点`走引用发表；预览帧（`expect_edits`/`_interim_send`）永不进一次性卡，防静态卡先行+预览编辑双贴 |
| 清理 | 收`≥200`门槛后，面板12行截断与推理2000二次截断一并收掉（200元素飞书硬上限保留，_enforce兜底）；网关侧15行那刀在先，插件不再叠加 |
| 版本 | `plugin.yaml: version 2.0.31`（与本条对齐）；`requires_hermes>=0.23`、`provides_hooks: []`维持 |
| 修复 | 卡片引用锚点：入站锚存根 + 出站回退——取证实锤网关进度/流式通道 `send(reply_to=None, metadata=None)`（anchor-trace 17:52:55），metadata 回路覆盖不了进度首帧 → 卡片永远直发。现在入站事件记锚（`_handle_message_with_guards` 覆写），出站无显式锚且无 metadata 时回退最近入站用户消息 ID（`_resolve_outbound_anchor`，10 分钟 TTL，om_ 前缀校验，cron/notify 带标记投递不回退）——与内置飞书"回复触发消息"同语义 |
| 修复 | 页脚 model 字段会话化：`_resolve_gateway_model` 只读 config.yaml，`/model` 会话切换（model=auto provider=owen）对它不可见 → 页脚显示过期模型。现在入站时记录 session_key（官方 `build_session_key`），定稿页脚优先查会话级 override（`session_store.get_model_override`），无 override 回退 config 值 |
| 验证 | `hermes plugins validate` Passed（仅剩`private core imports`/`dump_all_env`两⚠）；`pytest tests/` 759 passed（2 deselected存量POSIX断言，含新增 test_v233_inbound_anchor 7例）；**真机闭环：卡片引用用户消息（reply_card branch）已验收、页脚 model 显示会话实际模型（auto）已验收**，trace 诊断日志已删 |

## v2.0.30（2026-11-06）

| 类型 | 变更 |
|------|------|
| 修复 | clarify 逻辑归位内置：删除插件自建的 clarify 平行协议（自有状态字典 + `select`/`input_submit`/`retry_submit` token + `_handle_card_action_event` 旁路入口）。根因：Hermes 0.23.0 内置按 `_CARD_ACTION_ROUTES` 同步路由 `hermes_clarify_action`，先于插件入口命中内置 `_handle_clarify_card_action`，其查 `self._clarify_state[clarify_id]` 为空 → `logger.debug` 静默丢弃返回空响应，用户点击零反馈、134s 超时兜底。修复后 `send_clarify` 仅做 `composer.suspend_for_clarify()`（流式卡挂起）再 `super().send_clarify()`，发卡/状态/回调/retire 全走内置协议 |
| 修复 | 继承面探测更新：`_probe_override_surface` 改查 `_CARD_ACTION_ROUTES` 存在性，替代已过时的 `_handle_card_action_event` 入口检查（该方法现仅兜底未命中路由的动作） |
| 行为变更 | clarify 卡形态由插件 CardKit 2.0（下拉框 + 输入框 + 三态）变为内置编号按钮 + Other；自定义输入走内置「Other → 打字下一条」路径（网关拦截文本 clarify 回答，行为一致）；流式卡暂停/续流不受影响 |
| 清理 | `plugin/clarify.py` 成为孤儿模块（adapter 不再引用），本版保留文件、待线上验证后移除，连同 CardKit 的 clarify 卡构建一并退役 |
| 验证 | 真飞书实测：点击 resolve 11.94s（修复前 134.36s 超时），日志 `Feishu clarify button resolved` + 同卡续流；新增回归测试 `tests/test_clarify_delegation.py`；相关 pytest 101 passed（另有 2 个 `test_config.py` POSIX 路径断言在 Windows 下的存量失败，与本次无关） |

## v2.0.29（2026-10-27）

| 类型 | 变更 |
|------|------|
| 说明 | V2 线唯一发版条目，合并 v2.0.0 → v2.0.28 全部迭代；V1（1.8.4）→ V2 升级步骤见 README「从 V1 升级」，agent 手册见 SKILL.md 第 6 节 |
| 重构 | standalone 钩子插件（运行时 monkey-patch GatewayRunner / FeishuAdapter）→ 正规 platform 插件：`FeishuStreamingAdapter` 继承内置 `FeishuAdapter`（WebSocket/webhook、媒体、threads、群门控、cron 投递能力零损失），官方 `register_platform` 协议注册；删除 `patching/`、`controller/`（钩子与 token 级控制器）；平台名 `feishu-streaming` 与原生 `feishu` 二选一，改回即整体回滚，无运行时残留 |
| 重构 | 新增 composer 帧重组引擎：官方 metadata 四通道分类（answer 流 / progress 面板 / interim / final）→ CardKit v2.0 卡片生命周期，per-chat 帧串行化；clarify 交互卡片闭环（select/input/button/retry 四分支 + 操作者授权 fail-closed） |
| 新增 | native streaming 通道：适配器声明官方 `SUPPORTS_NATIVE_STREAMING`，答案流走 `send_stream_frame` 原生帧——工具边界不封卡、单卡全回合；任何帧失败自动回落 edit/send；`native_streaming: false` 一键回 edit-based |
| 新增 | agent loop 状态面板：工具行/思考行实时渲染（真实 progress 模板结构化解析、思考按轮分组、单工具耗时、官方图标 token、思考正文 markdown 渲染）；纯 answer 回合面板懒渲染（无空壳）；DeepSeek reasoning 隐藏流经官方 `on_stream_delta` 观察者钩子回灌面板（`stream_reasoning_deltas: true`） |
| 新增 | 卡片 reply 引用触发消息（私聊/群聊；锚点非 `om_` 或 reply 失败自动降级直发）；cron 定时投递卡片化（任务名标题 + job_id 溯源页脚）；回合外投递与 ≥200 字长文一次性静态卡（`oneshot_cards` 可关）；子代理失败/超时通知并入面板或 early-create 回合卡；页脚 `reasoning` 推理等级；`card_style.text_size` 自定义字号（完全 opt-in，未配置零注入） |
| 新增 | clarify 暂停/续流：澄清等待期卡片保持「进行中」+ 面板暂停行，选择后**同一张卡**续流至定稿，一次澄清回合一张卡（`clarify_suspend_sec`，默认 1.2s，0 = 关闭） |
| 修复 | 稳定性主线（真飞书实测沉淀）：300317 sequence 冲突对齐重发自愈、长回合断卡（GC 回收条件）、burst 帧多孤儿卡（帧串行化）、一问多卡（stream_element 空串守卫）、emoji 开头 answer 快照误拆进面板（行语法扫描根治）、status 通报幽灵卡、孤儿卡看门狗（回合外投递永不挂卡）、clarify fallback 假确认、双 finalize 幂等、200 元素上限裁剪、流式光标剥除、思考行吸附与答案复读过滤、围栏内文本不被误改写、长文切点围栏闭合校验 |
| 兼容 | hermes-agent ≥ v0.22（`SUPPORTS_NATIVE_STREAMING`；启动 fail-fast 探测，失配即报点位）；plugin.yaml 声明 `python_dependencies`（PEP 508）；`requires-python >=3.11,<3.15`（官方运行时 3.14）；lark-oapi ≥ 1.6.4（≥1.7.x 回调类路径迁移已多候选兼容） |
| 清理 | V1 遗留死代码/死配置/死测试分批清除（钩子层约 2700 行 + 后续累计约千行）；删除 `state/`、`flush/` 遗留包 |
| 文档 | 文档体系重组：README（人类向：项目说明 + 部署/升级）、SKILL.md（agent 向：安装/验证/升级手册）、API.md（配置键位 + 出站帧契约）、CHANGELOG.md 同归 docs/；CI：Gitee → GitHub 全分支 + tag 每小时强制镜像、PR/Issue 双向飞书通知、hermes 上游发版飞书监控 |
| 已知 | 页脚 cost/tokens/cache 字段在 V2 数据契约下不可达（配置自动省略）；卡片转发复制为飞书平台默认能力（`enable_forward`），插件不额外干预 |
| 验证 | 真飞书 E2E 11 场景（`scripts/e2e_v2.py`，hermes v0.21.6/v0.22 + Python 3.14）；全量 pytest 771 passed |
