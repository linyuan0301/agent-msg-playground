"""
Agent Message Protocol Playground
==================================
单文件 Python 脚本，模拟多 agent 消息协议的核心设计：
- 消息结构（Message dataclass）
- 消息总线（MessageBus）：send / request / broadcast
- Agent inbox 队列 + async 消息处理
- 交互式 CLI

运行：python agent_msg_playground.py
"""

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

# ──────────────────────────────────────────────
# ANSI 颜色常量（无第三方库）
# ──────────────────────────────────────────────
RESET  = "\033[0m"
BOLD   = "\033[1m"
WHITE  = "\033[97m"
BLUE   = "\033[94m"
GREEN  = "\033[92m"
YELLOW = "\033[93m"
CYAN   = "\033[96m"
RED    = "\033[91m"
DIM    = "\033[2m"

AGENT_COLORS = {
    "Planner":    BLUE,
    "Researcher": GREEN,
    "Writer":     YELLOW,
    "User":       WHITE,
}

def colorize(name: str, text: str) -> str:
    color = AGENT_COLORS.get(name, WHITE)
    return f"{color}{text}{RESET}"


# ──────────────────────────────────────────────
# 核心数据结构
# ──────────────────────────────────────────────
def short_id(prefix: str = "msg") -> str:
    """生成短 ID，如 msg-a3f2。真实系统中可用 ULID 保证全局有序。"""
    return f"{prefix}-{uuid.uuid4().hex[:4]}"


@dataclass
class Message:
    """
    协议设计决策：
    - reply_to 字段实现 request/response 配对，避免用全局序号（序号在分布式环境不可靠）
    - type 区分消息语义，便于 bus 做路由策略（如 broadcast 不回 response）
    - timestamp 使用 float epoch，便于跨节点对比（实际需 NTP 同步或逻辑时钟）
    """
    id:         str
    sender:     str
    receiver:   str          # 具体 agent 名 或 '__broadcast__'
    type:       str          # 'request' / 'response' / 'broadcast'
    payload:    dict
    reply_to:   Optional[str] = None
    timestamp:  float = field(default_factory=time.time)


# ──────────────────────────────────────────────
# MessageBus
# ──────────────────────────────────────────────
class MessageBus:
    """
    协议设计决策：
    - pending_requests: dict[msg_id → (Event, response_holder)] 实现 async request/await response
    - 所有消息写入 history（append-only log），便于回放和调试
    - PROTOCOL NOTE: 真实系统需要 dedup（消息 id 去重）防止网络重传导致重复处理
    """

    def __init__(self):
        # agent_name → asyncio.Queue（inbox）
        self._inboxes: dict[str, asyncio.Queue] = {}
        # 等待中的 request：request_id → (Event, [response])
        self._pending: dict[str, tuple[asyncio.Event, list[Message]]] = {}
        # 全量消息历史（append-only）
        self.history: list[Message] = []
        # 已知 agent 列表（用于 broadcast）
        self._agents: list[str] = []

    def register(self, name: str) -> asyncio.Queue:
        """注册 agent，返回其 inbox queue。"""
        q: asyncio.Queue = asyncio.Queue()
        self._inboxes[name] = q
        self._agents.append(name)
        return q

    def _log(self, msg: Message):
        """打印路由日志，并记入历史。"""
        ts = time.strftime("%H:%M:%S", time.localtime(msg.timestamp))
        color = AGENT_COLORS.get(msg.sender, WHITE)
        rcolor = AGENT_COLORS.get(msg.receiver, DIM)
        reply_tag = f" {DIM}↩{msg.reply_to}{RESET}" if msg.reply_to else ""
        print(
            f"  {DIM}[{ts}]{RESET} "
            f"{color}{msg.sender}{RESET} → "
            f"{rcolor}{msg.receiver}{RESET} "
            f"| {CYAN}{msg.type}{RESET} "
            f"| {DIM}{msg.id}{RESET}"
            f"{reply_tag}"
        )
        self.history.append(msg)

    def send(self, msg: Message):
        """
        投递消息到目标 inbox。
        PROTOCOL NOTE: receiver 不存在时应返回 error response，而非静默丢弃。
        这里用 print 警告；真实系统应发回 DeadLetter 消息。
        """
        self._log(msg)

        if msg.receiver == "__broadcast__":
            for name, q in self._inboxes.items():
                if name != msg.sender:
                    q.put_nowait(msg)
            return

        # 先唤醒等待的 request（即使 receiver 没有 inbox，如 "User" CLI 方）
        # PROTOCOL NOTE: response 的 delivery 和 request 的唤醒必须解耦；
        # 调用方（User CLI）通过 pending_requests 机制接收，不需要 inbox。
        if msg.type == "response" and msg.reply_to in self._pending:
            event, holder = self._pending[msg.reply_to]
            holder.append(msg)
            event.set()

        if msg.receiver not in self._inboxes:
            # 只对非 response 消息报 error（response 已通过 Event 送达）
            if msg.type != "response":
                print(f"  {RED}[BUS ERROR] Unknown receiver: {msg.receiver}{RESET}")
            return

        self._inboxes[msg.receiver].put_nowait(msg)

    async def request(
        self,
        sender: str,
        receiver: str,
        payload: dict,
        timeout: float = 5.0,
    ) -> Message:
        """
        发送 request 并等待对应 response。
        PROTOCOL NOTE:
        - timeout 防止 receiver 崩溃时永久阻塞（真实系统还需 retry + backoff）
        - asyncio.Event 实现低开销的单次等待，避免轮询
        """
        msg = Message(
            id=short_id("req"),
            sender=sender,
            receiver=receiver,
            type="request",
            payload=payload,
        )
        event = asyncio.Event()
        holder: list[Message] = []
        self._pending[msg.id] = (event, holder)

        self.send(msg)

        try:
            await asyncio.wait_for(event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            print(f"  {RED}[TIMEOUT] No response from {receiver} within {timeout}s{RESET}")
            del self._pending[msg.id]
            # 返回一个错误 response，上层可检查 payload['error']
            return Message(
                id=short_id("err"),
                sender=receiver,
                receiver=sender,
                type="response",
                payload={"error": "timeout"},
                reply_to=msg.id,
            )

        del self._pending[msg.id]
        return holder[0]

    def broadcast(self, sender: str, payload: dict) -> Message:
        """
        广播消息给所有其他 agent。
        PROTOCOL NOTE: broadcast 不等待响应；agent 可选择性回 response 到 sender inbox。
        """
        msg = Message(
            id=short_id("brd"),
            sender=sender,
            receiver="__broadcast__",
            type="broadcast",
            payload=payload,
        )
        self.send(msg)
        return msg


# ──────────────────────────────────────────────
# Agent 基类
# ──────────────────────────────────────────────
class BaseAgent:
    """
    每个 agent 有独立的 inbox Queue，后台 task 持续消费。
    PROTOCOL NOTE: inbox 容量应有上限（backpressure），防止慢消费者 OOM。
    """

    def __init__(self, name: str, bus: MessageBus):
        self.name = name
        self.bus = bus
        self.inbox = bus.register(name)
        self._task: Optional[asyncio.Task] = None

    def start(self):
        self._task = asyncio.get_event_loop().create_task(self._run())

    async def _run(self):
        while True:
            msg: Message = await self.inbox.get()
            # PROTOCOL NOTE: 每条消息独立 handle，异常不影响后续消息（隔离性）
            try:
                await self.handle_message(msg)
            except Exception as e:
                print(f"  {RED}[{self.name} ERROR] {e}{RESET}")
            self.inbox.task_done()

    async def handle_message(self, msg: Message):
        raise NotImplementedError

    def _reply(self, original: Message, payload: dict) -> Message:
        resp = Message(
            id=short_id("res"),
            sender=self.name,
            receiver=original.sender,
            type="response",
            payload=payload,
            reply_to=original.id,
        )
        self.bus.send(resp)
        return resp


# ──────────────────────────────────────────────
# 3 个具体 Agent
# ──────────────────────────────────────────────
class PlannerAgent(BaseAgent):
    """将任务拆解为子任务列表。"""

    async def handle_message(self, msg: Message):
        if msg.type in ("request", "broadcast"):
            topic = msg.payload.get("topic", "unknown task")
            await asyncio.sleep(0.1)  # 模拟处理延迟
            self._reply(msg, {
                "result": "task_plan",
                "tasks": [
                    f"[1] Research background on: {topic}",
                    f"[2] Draft outline for: {topic}",
                    f"[3] Review and finalize: {topic}",
                ],
            })


class ResearcherAgent(BaseAgent):
    """返回搜索结果摘要。"""

    async def handle_message(self, msg: Message):
        if msg.type in ("request", "broadcast"):
            topic = msg.payload.get("topic", "unknown topic")
            await asyncio.sleep(0.15)
            self._reply(msg, {
                "result": "search_summary",
                "sources": [
                    f"Source A: Overview of {topic} — published 2025",
                    f"Source B: Deep-dive into {topic} mechanisms",
                    f"Source C: Recent advances in {topic} (2026)",
                ],
                "summary": f"{topic} is a rapidly evolving field with significant implications.",
            })


class WriterAgent(BaseAgent):
    """生成文本草稿。"""

    async def handle_message(self, msg: Message):
        if msg.type in ("request", "broadcast"):
            topic = msg.payload.get("topic", "general topic")
            outline = msg.payload.get("outline", [])
            await asyncio.sleep(0.1)
            draft = f"# {topic}\n\n"
            if outline:
                for item in outline:
                    draft += f"## {item}\n[Draft content for this section...]\n\n"
            else:
                draft += "## Introduction\n[Compelling opening about the topic...]\n\n"
                draft += "## Main Body\n[Core arguments and evidence...]\n\n"
                draft += "## Conclusion\n[Summary and forward-looking statement...]\n\n"
            self._reply(msg, {
                "result": "draft",
                "draft": draft,
            })


# ──────────────────────────────────────────────
# 显示工具函数
# ──────────────────────────────────────────────
def print_header():
    print(f"\n{BOLD}{CYAN}{'═'*55}{RESET}")
    print(f"{BOLD}{CYAN}   Agent Message Protocol Playground{RESET}")
    print(f"{BOLD}{CYAN}{'═'*55}{RESET}")
    legend = "  ".join(colorize(n, f"● {n}") for n in ["Planner","Researcher","Writer","User"])
    print(f"  {legend}\n")


def print_menu():
    print(f"\n{BOLD}Menu:{RESET}")
    print(f"  {CYAN}1{RESET}  Send request as User → any agent")
    print(f"  {CYAN}2{RESET}  Broadcast from User → all agents")
    print(f"  {CYAN}3{RESET}  Agent chain: User → Planner → Researcher → Writer")
    print(f"  {CYAN}4{RESET}  Print message history")
    print(f"  {CYAN}5{RESET}  Exit")
    print()


def print_response(resp: Message):
    color = AGENT_COLORS.get(resp.sender, WHITE)
    print(f"\n  {color}{BOLD}← {resp.sender}{RESET} responded:")
    payload = resp.payload
    if "error" in payload:
        print(f"    {RED}Error: {payload['error']}{RESET}")
        return
    result_type = payload.get("result", "")
    if result_type == "task_plan":
        for t in payload.get("tasks", []):
            print(f"    {BLUE}•{RESET} {t}")
    elif result_type == "search_summary":
        print(f"    {DIM}Summary:{RESET} {payload.get('summary','')}")
        for s in payload.get("sources", []):
            print(f"    {GREEN}•{RESET} {s}")
    elif result_type == "draft":
        lines = payload.get("draft","").strip().split("\n")
        for line in lines:
            print(f"    {YELLOW}{line}{RESET}" if line.startswith("#") else f"    {line}")
    else:
        for k, v in payload.items():
            print(f"    {k}: {v}")


def print_history(history: list[Message]):
    """按 reply 层级缩进打印历史。"""
    if not history:
        print(f"  {DIM}(no messages yet){RESET}")
        return

    # 建立 id → children 映射
    children: dict[Optional[str], list[Message]] = {}
    for m in history:
        children.setdefault(m.reply_to, []).append(m)

    def render(msg: Message, indent: int):
        ts = time.strftime("%H:%M:%S", time.localtime(msg.timestamp))
        pad = "  " * indent
        sc = AGENT_COLORS.get(msg.sender, WHITE)
        rc = AGENT_COLORS.get(msg.receiver, DIM)
        type_badge = f"{CYAN}{msg.type}{RESET}"
        preview = ""
        if "topic" in msg.payload:
            preview = f" — topic: \"{msg.payload['topic']}\""
        elif "result" in msg.payload:
            preview = f" — result: {msg.payload['result']}"
        print(
            f"  {pad}{DIM}[{ts}]{RESET} "
            f"{sc}{msg.sender}{RESET}→{rc}{msg.receiver}{RESET} "
            f"[{type_badge}] {DIM}{msg.id}{RESET}{preview}"
        )
        for child in children.get(msg.id, []):
            render(child, indent + 1)

    print(f"\n{BOLD}  Message History ({len(history)} messages):{RESET}")
    for root in children.get(None, []):
        render(root, 0)


def print_chain_diagram(msgs: list[Message]):
    """ASCII 消息流示意图。"""
    print(f"\n{BOLD}{CYAN}  Agent Chain Flow:{RESET}")
    print()
    nodes = ["User", "Planner", "Researcher", "Writer"]
    colors = [WHITE, BLUE, GREEN, YELLOW]
    row = "  "
    for i, (n, c) in enumerate(zip(nodes, colors)):
        row += f"{c}{BOLD}{n}{RESET}"
        if i < len(nodes) - 1:
            row += f"  {DIM}──→{RESET}  "
    print(row)

    print(f"\n  {DIM}Request flow:{RESET}")
    steps = [
        ("User",       "Planner",    "topic"),
        ("Planner",    "Researcher", "tasks[0] as topic"),
        ("Researcher", "Writer",     "summary as outline"),
    ]
    for src, dst, note in steps:
        sc = AGENT_COLORS.get(src, WHITE)
        dc = AGENT_COLORS.get(dst, WHITE)
        print(f"    {sc}{src}{RESET} {DIM}──request──▶{RESET} {dc}{dst}{RESET}  {DIM}({note}){RESET}")

    print(f"\n  {DIM}Response flow:{RESET}")
    for src, dst, _ in reversed(steps):
        sc = AGENT_COLORS.get(src, WHITE)
        dc = AGENT_COLORS.get(dst, WHITE)
        print(f"    {dc}{dst}{RESET} {DIM}──response─▶{RESET} {sc}{src}{RESET}")

    print()
    for msg in msgs:
        ts = time.strftime("%H:%M:%S", time.localtime(msg.timestamp))
        sc = AGENT_COLORS.get(msg.sender, WHITE)
        rc = AGENT_COLORS.get(msg.receiver, DIM)
        print(
            f"    {DIM}[{ts}]{RESET} {sc}{msg.sender}{RESET}"
            f" ──{CYAN}{msg.type}{RESET}──▶ "
            f"{rc}{msg.receiver}{RESET}  {DIM}{msg.id}{RESET}"
        )


# ──────────────────────────────────────────────
# CLI 操作函数
# ──────────────────────────────────────────────
AGENT_NAMES = ["Planner", "Researcher", "Writer"]


async def cmd_send_request(bus: MessageBus):
    """用户向指定 agent 发送 request。"""
    print(f"  Agents: {' / '.join(colorize(n,n) for n in AGENT_NAMES)}")
    target = await asyncio.to_thread(input, "  Choose receiver: ")
    target = target.strip().capitalize()
    if target not in AGENT_NAMES:
        print(f"  {RED}Unknown agent: {target}{RESET}")
        return
    topic = await asyncio.to_thread(input, "  Enter topic/question: ")

    print(f"\n  {DIM}Routing log:{RESET}")
    resp = await bus.request("User", target, {"topic": topic.strip()})
    print_response(resp)


async def cmd_broadcast(bus: MessageBus):
    """User 广播消息给所有 agent，收集所有响应。"""
    topic = await asyncio.to_thread(input, "  Broadcast topic: ")
    msg = bus.broadcast("User", {"topic": topic.strip()})

    print(f"\n  {DIM}Waiting for agent responses...{RESET}")
    # 给所有 agent 处理时间
    await asyncio.sleep(0.5)

    # 从历史中找到回复这条广播的 response
    resps = [m for m in bus.history if m.reply_to == msg.id and m.type == "response"]
    for resp in resps:
        print_response(resp)

    if not resps:
        print(f"  {DIM}(no responses received){RESET}")


async def cmd_agent_chain(bus: MessageBus):
    """
    串联请求链：User → Planner → Researcher → Writer
    展示 agent 之间如何协作完成一个任务。
    """
    topic = await asyncio.to_thread(input, "  Enter a topic for the chain: ")
    topic = topic.strip()
    chain_msgs: list[Message] = []

    print(f"\n  {DIM}─── Step 1: User → Planner ───{RESET}")
    plan_resp = await bus.request("User", "Planner", {"topic": topic})
    chain_msgs.append(plan_resp)
    print_response(plan_resp)

    # 取 Planner 的第一个 task 作为 Researcher 的输入
    first_task = (plan_resp.payload.get("tasks") or [topic])[0]
    research_topic = first_task.replace("[1] Research background on: ", "")

    print(f"\n  {DIM}─── Step 2: Planner → Researcher ───{RESET}")
    # PROTOCOL NOTE: 真实 agent chain 中，中间 agent 会作为 sender 转发请求
    # 这里简化为 Planner 名义发出（通过 bus.request 第一个参数传递）
    research_resp = await bus.request("Planner", "Researcher", {"topic": research_topic})
    chain_msgs.append(research_resp)
    print_response(research_resp)

    # 取 summary + sources 作为 Writer 的 outline
    summary = research_resp.payload.get("summary", "")
    sources = research_resp.payload.get("sources", [])
    outline = [summary] + sources[:2] if summary else sources

    print(f"\n  {DIM}─── Step 3: Researcher → Writer ───{RESET}")
    draft_resp = await bus.request("Researcher", "Writer", {"topic": topic, "outline": outline})
    chain_msgs.append(draft_resp)
    print_response(draft_resp)

    # 收集整条链的所有消息（request + response）
    all_chain = [m for m in bus.history if m.sender in ("User","Planner","Researcher","Writer")
                 and m.timestamp >= chain_msgs[0].timestamp - 1]

    print_chain_diagram(all_chain)


async def cmd_history(bus: MessageBus):
    print_history(bus.history)


# ──────────────────────────────────────────────
# main
# ──────────────────────────────────────────────
async def main():
    bus = MessageBus()

    # 初始化并启动 agent
    planner    = PlannerAgent("Planner", bus)
    researcher = ResearcherAgent("Researcher", bus)
    writer     = WriterAgent("Writer", bus)
    for agent in (planner, researcher, writer):
        agent.start()

    print_header()

    # CLI 主循环
    while True:
        print_menu()
        choice = await asyncio.to_thread(input, f"{BOLD}> {RESET}")
        choice = choice.strip()

        if choice == "1":
            await cmd_send_request(bus)
        elif choice == "2":
            await cmd_broadcast(bus)
        elif choice == "3":
            await cmd_agent_chain(bus)
        elif choice == "4":
            await cmd_history(bus)
        elif choice in ("5", "q", "quit", "exit"):
            print(f"\n  {DIM}Bye.{RESET}\n")
            break
        else:
            print(f"  {RED}Unknown choice: {choice!r}{RESET}")


if __name__ == "__main__":
    asyncio.run(main())


# ══════════════════════════════════════════════════════════════
# Protocol Design Decisions Validated by This Playground
# ══════════════════════════════════════════════════════════════
#
# 1. MESSAGE ID + REPLY_TO 配对
#    request/response 通过 reply_to 绑定，无需全局序号。
#    分布式环境下 UUID 比递增序号更安全（无中心化依赖）。
#
# 2. ASYNC REQUEST/AWAIT (pending_requests + asyncio.Event)
#    避免轮询；Event.set() 精确唤醒等待方。
#    真实系统可升级为 Promise/Future + timeout chain。
#
# 3. TIMEOUT 作为一等公民
#    bus.request() 必须有 timeout 参数，防止 receiver 崩溃时
#    调用方永久阻塞。超时返回 error response，上层可重试。
#
# 4. DEAD LETTER / UNKNOWN RECEIVER
#    send() 检查 receiver 是否注册，未注册时打印警告。
#    真实系统应发回 DeadLetter 消息，让 sender 知道投递失败。
#
# 5. BROADCAST VS REQUEST
#    broadcast 不等待 response（fire-and-forget）；
#    agent 可选择性回复，适合「通知」语义。
#    request 强制 1:1 回复，适合「查询/任务」语义。
#
# 6. INBOX QUEUE 隔离
#    每个 agent 独享 Queue，天然隔离——慢消费者不阻塞其他 agent。
#    真实系统需设置 maxsize 防止无界积压（backpressure）。
#
# 7. AGENT CHAIN（有向消息传递）
#    中间 agent 以自己的名义转发请求，sender 字段反映真实发送者。
#    这使得 reply_to 链可完整追溯调用栈（类似分布式 trace）。
#
# 8. APPEND-ONLY HISTORY
#    所有消息追加到 bus.history，永不修改。
#    这是 event sourcing 的基础——状态可从消息序列重放得到。
#
# 9. 消息去重（未实现，但已标注）
#    真实网络中消息可能重传，bus 应维护已处理 id 集合，
#    检测重复并丢弃，保证 exactly-once 语义。
#
# 10. SENDER 身份验证（未实现）
#     任何调用方都可以声明任意 sender 名。
#     真实系统需在 bus 层做身份验证（token / capability）。
# ══════════════════════════════════════════════════════════════
