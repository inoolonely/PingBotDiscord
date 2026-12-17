from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import aiohttp
import discord
from aiohttp import web
from croniter import croniter
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv

load_dotenv()

# --- Database (SQLite) ---
DATA_DIR = Path(__file__).resolve().parent / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)
_conn = sqlite3.connect(DATA_DIR / "pingbot.sqlite", check_same_thread=False)
_conn.row_factory = sqlite3.Row
_conn.execute("PRAGMA foreign_keys = ON;")
_conn.execute("PRAGMA journal_mode = WAL;")
_conn.executescript(
    """
    CREATE TABLE IF NOT EXISTS jobs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        url TEXT NOT NULL,
        method TEXT NOT NULL DEFAULT 'GET',
        headers TEXT NOT NULL DEFAULT '{}',
        body TEXT DEFAULT NULL,
        cron_expr TEXT NOT NULL,
        timezone TEXT NOT NULL DEFAULT 'Asia/Ho_Chi_Minh',
        timeout_ms INTEGER NOT NULL DEFAULT 15000,
        enabled INTEGER NOT NULL DEFAULT 1,
        max_failures INTEGER NOT NULL DEFAULT 5,
        consecutive_failures INTEGER NOT NULL DEFAULT 0,
        last_status TEXT NOT NULL DEFAULT 'PENDING',
        last_http_code INTEGER DEFAULT NULL,
        last_latency_ms INTEGER DEFAULT NULL,
        last_error TEXT DEFAULT NULL,
        last_run_at INTEGER DEFAULT NULL,
        next_run_at INTEGER DEFAULT NULL,
        total_runs INTEGER NOT NULL DEFAULT 0,
        total_failures INTEGER NOT NULL DEFAULT 0,
        alert_channel_id TEXT DEFAULT NULL,
        created_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS execution_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id INTEGER NOT NULL,
        status TEXT NOT NULL,
        http_code INTEGER DEFAULT NULL,
        latency_ms INTEGER NOT NULL,
        error_message TEXT DEFAULT NULL,
        is_manual INTEGER NOT NULL DEFAULT 0,
        executed_at INTEGER NOT NULL,
        FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
    );
    CREATE INDEX IF NOT EXISTS idx_jobs_due ON jobs (enabled, next_run_at);
    CREATE INDEX IF NOT EXISTS idx_logs_job_time ON execution_logs (job_id, executed_at DESC);
    """
)
_conn.commit()


def db_get_job(identifier: str | int) -> dict[str, Any] | None:
    raw = str(identifier).strip()
    if raw.isdigit():
        row = _conn.execute("SELECT * FROM jobs WHERE id = ?", (int(raw),)).fetchone()
        if row:
            return dict(row)
    row = _conn.execute("SELECT * FROM jobs WHERE LOWER(name) = LOWER(?) LIMIT 1", (raw,)).fetchone()
    return dict(row) if row else None


def db_list_jobs() -> list[dict[str, Any]]:
    return [dict(r) for r in _conn.execute("SELECT * FROM jobs ORDER BY id ASC").fetchall()]


def db_record_run(
    job_id: int,
    *,
    status: str,
    http_code: int | None,
    latency_ms: int,
    error_message: str | None,
    is_manual: bool,
    executed_at: int,
    consecutive_failures: int,
    enabled: bool,
) -> dict[str, Any]:
    with _conn:
        _conn.execute(
            "INSERT INTO execution_logs (job_id, status, http_code, latency_ms, error_message, is_manual, executed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (job_id, status, http_code, latency_ms, error_message, 1 if is_manual else 0, executed_at),
        )
        _conn.execute(
            "DELETE FROM execution_logs WHERE job_id = ? AND id NOT IN "
            "(SELECT id FROM execution_logs WHERE job_id = ? ORDER BY executed_at DESC, id DESC LIMIT 100)",
            (job_id, job_id),
        )
        _conn.execute(
            "UPDATE jobs SET last_status=?, last_http_code=?, last_latency_ms=?, last_error=?, "
            "last_run_at=?, consecutive_failures=?, total_runs=total_runs+1, "
            "total_failures=total_failures+?, enabled=? WHERE id=?",
            (
                status,
                http_code,
                latency_ms,
                error_message,
                executed_at,
                consecutive_failures,
                1 if status == "DOWN" else 0,
                1 if enabled else 0,
                job_id,
            ),
        )
    return db_get_job(job_id)  # type: ignore[return-value]


# --- Helpers ---
def validate_url(url_str: str) -> tuple[bool, str]:
    parsed = urlparse(url_str.strip())
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        return False, "URL phải bắt đầu bằng http:// hoặc https:// và có domain hợp lệ."
    return True, parsed.geturl()


def next_cron_ms(cron_expr: str) -> int:
    return int(croniter(cron_expr, datetime.now()).get_next(datetime).timestamp() * 1000)


def status_badge(job: dict[str, Any]) -> str:
    if not job["enabled"]:
        return "⏸️ PAUSED"
    return {"UP": "🟢 UP", "DOWN": "🔴 DOWN"}.get(job["last_status"], "⏳ PENDING")


def format_uptime(job: dict[str, Any]) -> str:
    total = job["total_runs"]
    return "N/A" if not total else f"{((total - job['total_failures']) / total) * 100:.1f}%"


# --- Scheduler & Notifier ---
class PingScheduler:
    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self._running: set[int] = set()
        self._session: aiohttp.ClientSession | None = None
        self._task: asyncio.Task[None] | None = None

    async def _session_get(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def _send_alert(self, job: dict[str, Any], event: str, ex: dict[str, Any]) -> None:
        cid = job.get("alert_channel_id") or os.getenv("DEFAULT_ALERT_CHANNEL_ID")
        if not cid:
            return
        try:
            channel = self.bot.get_channel(int(cid)) or await self.bot.fetch_channel(int(cid))
            if not isinstance(channel, discord.abc.Messageable):
                return
            ts = int(ex["executed_at"] // 1000)
            http_txt = f"HTTP {ex['http_code']}" if ex["http_code"] else "No Response"
            err_txt = (ex["error_message"] or "HTTP Error")[:300]

            if event == "auto_disabled":
                embed = discord.Embed(
                    color=0x992D22,
                    title=f"⛔ Tự động tạm dừng: {job['name']} (#{job['id']})",
                    description=f"Thất bại **{job['consecutive_failures']}/{job['max_failures']}** lần liên tiếp.",
                )
                embed.add_field(name="Endpoint", value=f"`{job['method']} {job['url']}`", inline=False)
                embed.add_field(name="Lỗi cuối", value=f"`{http_txt}` • {ex['latency_ms']}ms\n```{err_txt}```", inline=False)
                embed.set_footer(text="Dùng /job toggle để bật lại.")
            elif event == "down":
                embed = discord.Embed(
                    color=0xED4245,
                    title=f"🔴 Cảnh báo DOWN: {job['name']} (#{job['id']})",
                    description=f"`{job['method']} {job['url']}`",
                )
                embed.add_field(name="Trạng thái", value=f"`{http_txt}` • {ex['latency_ms']}ms (<t:{ts}:R>)", inline=True)
                embed.add_field(name="Lỗi", value=f"```{err_txt}```", inline=False)
            else:
                embed = discord.Embed(
                    color=0x57F287,
                    title=f"🟢 Đã khôi phục (UP): {job['name']} (#{job['id']})",
                    description=f"`{job['method']} {job['url']}`",
                )
                embed.add_field(name="Trạng thái", value=f"`{http_txt}` • {ex['latency_ms']}ms (<t:{ts}:R>)", inline=True)
            await channel.send(embed=embed)
        except Exception as exc:
            print(f"[Alert] Lỗi gửi thông báo job #{job['id']}: {exc}")

    async def execute_job(self, job: dict[str, Any], *, is_manual: bool = False) -> dict[str, Any]:
        started_at = int(time.time() * 1000)
        t0 = time.perf_counter()
        status, http_code, err_msg = "DOWN", None, None

        headers = {"User-Agent": "PingBot/1.0"}
        timeout_s = max(1.0, (job.get("timeout_ms") or 15000) / 1000.0)

        session = await self._session_get()
        try:
            async with session.get(
                job["url"], headers=headers,
                timeout=aiohttp.ClientTimeout(total=timeout_s), allow_redirects=True,
            ) as resp:
                http_code = resp.status
                await resp.read()
                if 200 <= resp.status < 400:
                    status = "UP"
                else:
                    err_msg = f"HTTP {resp.status} {resp.reason or ''}".strip()
        except asyncio.TimeoutError:
            err_msg = f"Timeout sau {int(timeout_s)}s"
        except Exception as exc:
            err_msg = str(exc) or exc.__class__.__name__

        latency_ms = max(1, round((time.perf_counter() - t0) * 1000))
        prev_status = job["last_status"]
        failures = job["consecutive_failures"] + 1 if status == "DOWN" else 0
        enabled = bool(job["enabled"])
        auto_disabled = False

        if not is_manual and status == "DOWN" and job["max_failures"] > 0 and failures >= job["max_failures"] and enabled:
            enabled = False
            auto_disabled = True

        updated = db_record_run(
            job["id"],
            status=status,
            http_code=http_code,
            latency_ms=latency_ms,
            error_message=err_msg,
            is_manual=is_manual,
            executed_at=started_at,
            consecutive_failures=failures,
            enabled=enabled,
        )
        ex = {"status": status, "http_code": http_code, "latency_ms": latency_ms, "error_message": err_msg, "executed_at": started_at}

        if not is_manual:
            if auto_disabled:
                await self._send_alert(updated, "auto_disabled", ex)
            elif status == "DOWN" and prev_status != "DOWN":
                await self._send_alert(updated, "down", ex)
            elif status == "UP" and prev_status == "DOWN":
                await self._send_alert(updated, "recovered", ex)

        return {"job": updated, "execution": ex, "auto_disabled": auto_disabled}

    async def _run_wrapped(self, job: dict[str, Any]) -> None:
        try:
            res = await self.execute_job(job, is_manual=False)
            ex = res["execution"]
            tag = " [AUTO-DISABLED]" if res["auto_disabled"] else ""
            print(f"[Ping] #{job['id']} ({job['name']}) -> {ex['status']} | {ex['http_code'] or 'ERR'} | {ex['latency_ms']}ms{tag}")
        finally:
            self._running.discard(job["id"])

    async def _loop(self) -> None:
        now_ms = int(time.time() * 1000)
        for j in db_list_jobs():
            if j["enabled"] and (not j["next_run_at"] or j["next_run_at"] < now_ms - 5000):
                try:
                    _conn.execute("UPDATE jobs SET next_run_at=? WHERE id=?", (next_cron_ms(j["cron_expr"]), j["id"]))
                except Exception:
                    pass
        _conn.commit()
        print("[Scheduler] Đã khởi động.")

        while True:
            try:
                now_ms = int(time.time() * 1000)
                due = _conn.execute(
                    "SELECT * FROM jobs WHERE enabled = 1 AND next_run_at IS NOT NULL AND next_run_at <= ?", (now_ms,)
                ).fetchall()
                for row in due:
                    j = dict(row)
                    if j["id"] in self._running:
                        continue
                    try:
                        nxt = next_cron_ms(j["cron_expr"])
                        _conn.execute("UPDATE jobs SET next_run_at=? WHERE id=?", (nxt, j["id"]))
                        _conn.commit()
                    except Exception:
                        continue
                    self._running.add(j["id"])
                    asyncio.create_task(self._run_wrapped(j))
            except Exception as exc:
                print(f"[Scheduler] Tick error: {exc}")
            await asyncio.sleep(1)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._session and not self._session.closed:
            await self._session.close()


# --- Discord Bot & Slash Commands ---
SCHEDULE_CHOICES = [
    app_commands.Choice(name="Mỗi 1 phút (*/1 * * * *)", value="*/1 * * * *"),
    app_commands.Choice(name="Mỗi 5 phút (*/5 * * * *)", value="*/5 * * * *"),
    app_commands.Choice(name="Mỗi 10 phút (*/10 * * * *)", value="*/10 * * * *"),
    app_commands.Choice(name="Mỗi 15 phút (*/15 * * * *)", value="*/15 * * * *"),
    app_commands.Choice(name="Mỗi 30 phút (*/30 * * * *)", value="*/30 * * * *"),
    app_commands.Choice(name="Mỗi 1 giờ (0 * * * *)", value="0 * * * *"),
]

METHOD_CHOICES = [
    app_commands.Choice(name="GET", value="GET"),
    app_commands.Choice(name="POST", value="POST"),
    app_commands.Choice(name="HEAD", value="HEAD"),
]


class PingBot(commands.Bot):
    def __init__(self) -> None:
        super().__init__(command_prefix="!", intents=discord.Intents.default())
        self.scheduler = PingScheduler(self)
        self._health_runner: web.AppRunner | None = None

    async def setup_hook(self) -> None:
        guild_id = os.getenv("GUILD_ID", "").strip()
        if guild_id:
            guild = discord.Object(id=int(guild_id))
            self.tree.copy_global_to(guild=guild)
            await self.tree.sync(guild=guild)
            print(f"[Discord] Đã đồng bộ slash commands cho Guild {guild_id}.")
        else:
            await self.tree.sync()
            print("[Discord] Đã đồng bộ slash commands Global.")

        # Health server
        app = web.Application()
        app.router.add_get("/", lambda _: web.json_response({"status": "ok"}))
        app.router.add_get("/health", lambda _: web.json_response({"status": "ok"}))
        self._health_runner = web.AppRunner(app)
        await self._health_runner.setup()
        port = int(os.getenv("PORT", "8080"))
        await web.TCPSite(self._health_runner, "0.0.0.0", port).start()
        print(f"[HealthServer] http://localhost:{port}/health")

        self.scheduler.start()

    async def on_ready(self) -> None:
        print(f"✅ Bot đã đăng nhập: {self.user}")

    async def close(self) -> None:
        await self.scheduler.stop()
        if self._health_runner:
            await self._health_runner.cleanup()
        await super().close()


bot = PingBot()
job_group = app_commands.Group(name="job", description="Quản lý cronjob ping bot/endpoint")


async def job_autocomplete(interaction: discord.Interaction, current: str) -> list[app_commands.Choice[str]]:
    pattern = f"%{current}%"
    rows = _conn.execute(
        "SELECT id, name, enabled, last_status FROM jobs WHERE LOWER(name) LIKE LOWER(?) OR CAST(id AS TEXT) LIKE ? ORDER BY id ASC LIMIT 25",
        (pattern, pattern),
    ).fetchall()
    return [
        app_commands.Choice(name=f"#{r['id']} — {r['name']} ({r['last_status'] if r['enabled'] else 'PAUSED'})"[:100], value=str(r["id"]))
        for r in rows
    ]


@job_group.command(name="add", description="Tạo job ping URL mới")
@app_commands.choices(schedule=SCHEDULE_CHOICES)
async def job_add(
    interaction: discord.Interaction,
    name: str,
    url: str,
    schedule: app_commands.Choice[str] | None = None,
    cron: str | None = None,
    timeout: app_commands.Range[int, 1, 60] = 15,
    max_failures: app_commands.Range[int, 0, 50] = 5,
    alert_channel: discord.TextChannel | None = None,
) -> None:
    ok_url, url_val = validate_url(url)
    if not ok_url:
        await interaction.response.send_message(f"❌ {url_val}", ephemeral=True)
        return

    cron_expr = (cron.strip() if cron else None) or (schedule.value if schedule else "*/5 * * * *")
    try:
        nxt_ms = next_cron_ms(cron_expr)
    except Exception as exc:
        await interaction.response.send_message(f"❌ Cron không hợp lệ: `{exc}`", ephemeral=True)
        return

    cur = _conn.execute(
        "INSERT INTO jobs (name, url, method, headers, body, cron_expr, timeout_ms, enabled, max_failures, next_run_at, alert_channel_id, created_at) "
        "VALUES (?, ?, 'GET', '{}', NULL, ?, ?, 1, ?, ?, ?, ?)",
        (
            name.strip(), url_val,
            cron_expr, timeout * 1000, max_failures, nxt_ms,
            str(alert_channel.id) if alert_channel else str(interaction.channel_id), int(time.time() * 1000),
        ),
    )
    _conn.commit()
    job_id = cur.lastrowid

    embed = discord.Embed(color=0x57F287, title=f"✅ Đã tạo Job #{job_id}: {name.strip()}")
    embed.add_field(name="URL", value=f"`{url_val}`", inline=False)
    embed.add_field(name="Lịch chạy", value=f"`{cron_expr}`", inline=True)
    embed.add_field(name="Lần ping đầu", value=f"<t:{int(nxt_ms // 1000)}:R>", inline=True)
    await interaction.response.send_message(embed=embed)


@job_group.command(name="list", description="Xem danh sách tất cả cronjob")
async def job_list(interaction: discord.Interaction) -> None:
    jobs = db_list_jobs()
    if not jobs:
        await interaction.response.send_message("📭 Chưa có cronjob nào. Dùng `/job add` để tạo!", ephemeral=True)
        return

    lines = []
    for j in jobs[:20]:
        lat = f"{j['last_latency_ms']}ms" if j["last_latency_ms"] is not None else "-"
        code = f"HTTP {j['last_http_code']}" if j["last_http_code"] is not None else "-"
        nxt = f"<t:{int(j['next_run_at'] // 1000)}:R>" if j["enabled"] and j["next_run_at"] else "Đã tắt"
        lines.append(f"**#{j['id']} {j['name']}** — {status_badge(j)}\n`{j['method']}` {j['url']}\nCron: `{j['cron_expr']}` • Uptime: **{format_uptime(j)}** • {code} ({lat}) • Tiếp: {nxt}")

    embed = discord.Embed(color=0x5865F2, title=f"📋 Danh sách Cronjobs ({len(jobs)})", description="\n\n".join(lines))
    await interaction.response.send_message(embed=embed)


@job_group.command(name="info", description="Xem chi tiết & 10 lần ping gần nhất")
@app_commands.autocomplete(job=job_autocomplete)
async def job_info(interaction: discord.Interaction, job: str) -> None:
    item = db_get_job(job)
    if not item:
        await interaction.response.send_message(f"❌ Không tìm thấy job `{job}`.", ephemeral=True)
        return

    logs = _conn.execute("SELECT * FROM execution_logs WHERE job_id=? ORDER BY executed_at DESC, id DESC LIMIT 10", (item["id"],)).fetchall()
    hist = "\n".join(
        f"{'🟢' if l['status'] == 'UP' else '🔴'} <t:{int(l['executed_at'] // 1000)}:t> • "
        f"`{f'HTTP {l['http_code']}' if l['http_code'] else 'ERR'}` • **{l['latency_ms']}ms**"
        f"{' `[Test]`' if l['is_manual'] else ''}"
        f"{f' — {l['error_message'][:50]}' if l['error_message'] else ''}"
        for l in logs
    ) or "_Chưa có lịch sử._"

    embed = discord.Embed(color=0x5865F2, title=f"{status_badge(item)} • #{item['id']} {item['name']}")
    embed.add_field(name="Endpoint", value=f"`{item['method']} {item['url']}`", inline=False)
    embed.add_field(name="Cron", value=f"`{item['cron_expr']}`", inline=True)
    embed.add_field(name="Uptime", value=f"{format_uptime(item)} ({item['total_runs'] - item['total_failures']}/{item['total_runs']})", inline=True)
    embed.add_field(name="Lỗi liên tiếp", value=f"{item['consecutive_failures']}/{item['max_failures'] or '∞'}", inline=True)
    embed.add_field(name="📜 Lịch sử gần nhất", value=hist, inline=False)
    await interaction.response.send_message(embed=embed)


@job_group.command(name="run", description="Ping thử ngay lập tức (Test Run)")
@app_commands.autocomplete(job=job_autocomplete)
async def job_run(interaction: discord.Interaction, job: str) -> None:
    item = db_get_job(job)
    if not item:
        await interaction.response.send_message(f"❌ Không tìm thấy job `{job}`.", ephemeral=True)
        return
    await interaction.response.defer()
    ex = (await bot.scheduler.execute_job(item, is_manual=True))["execution"]
    is_up = ex["status"] == "UP"
    embed = discord.Embed(color=0x57F287 if is_up else 0xED4245, title=f"{'🟢' if is_up else '🔴'} Test Run: #{item['id']} {item['name']}")
    embed.add_field(name="Kết quả", value=f"{'UP' if is_up else 'DOWN'} • `{ex['http_code'] or 'No Response'}` • `{ex['latency_ms']}ms`")
    if ex["error_message"]:
        embed.add_field(name="Lỗi", value=f"```{ex['error_message'][:400]}```", inline=False)
    await interaction.followup.send(embed=embed)


@job_group.command(name="toggle", description="Bật hoặc tạm dừng cronjob")
@app_commands.autocomplete(job=job_autocomplete)
async def job_toggle(interaction: discord.Interaction, job: str) -> None:
    item = db_get_job(job)
    if not item:
        await interaction.response.send_message(f"❌ Không tìm thấy job `{job}`.", ephemeral=True)
        return
    new_en = 0 if item["enabled"] else 1
    if new_en:
        nxt = next_cron_ms(item["cron_expr"])
        _conn.execute("UPDATE jobs SET enabled=1, consecutive_failures=0, next_run_at=? WHERE id=?", (nxt, item["id"]))
        _conn.commit()
        await interaction.response.send_message(f"▶️ Đã **BẬT** `#{item['id']} {item['name']}` (tiếp theo: <t:{int(nxt // 1000)}:R>).")
    else:
        _conn.execute("UPDATE jobs SET enabled=0 WHERE id=?", (item["id"],))
        _conn.commit()
        await interaction.response.send_message(f"⏸️ Đã **TẠM DỪNG** `#{item['id']} {item['name']}`.")


@job_group.command(name="delete", description="Xóa cronjob")
@app_commands.autocomplete(job=job_autocomplete)
async def job_delete(interaction: discord.Interaction, job: str) -> None:
    item = db_get_job(job)
    if not item:
        await interaction.response.send_message(f"❌ Không tìm thấy job `{job}`.", ephemeral=True)
        return
    _conn.execute("DELETE FROM jobs WHERE id=?", (item["id"],))
    _conn.commit()
    await interaction.response.send_message(f"🗑️ Đã xóa `#{item['id']} {item['name']}`.")


@bot.tree.command(name="dashboard", description="Xem tổng quan trạng thái các cronjob")
async def dashboard_cmd(interaction: discord.Interaction) -> None:
    row = _conn.execute(
        "SELECT COUNT(*) AS total, COALESCE(SUM(enabled),0) AS active, "
        "COALESCE(SUM(CASE WHEN enabled=1 AND last_status='UP' THEN 1 ELSE 0 END),0) AS up_cnt, "
        "COALESCE(SUM(CASE WHEN enabled=1 AND last_status='DOWN' THEN 1 ELSE 0 END),0) AS down_cnt, "
        "COALESCE(SUM(total_runs),0) AS runs, COALESCE(SUM(total_failures),0) AS fails, "
        "ROUND(AVG(last_latency_ms)) AS avg_ms FROM jobs"
    ).fetchone()
    runs, fails = row["runs"], row["fails"]
    uptime = f"{((runs - fails) / runs) * 100:.2f}%" if runs else "100.00%"
    embed = discord.Embed(color=0xED4245 if row["down_cnt"] else 0x57F287, title="📊 PingBot Dashboard")
    embed.add_field(name="Jobs", value=f"Tổng: **{row['total']}** • Chạy: **{row['active']}**", inline=True)
    embed.add_field(name="Trạng thái", value=f"🟢 UP: **{row['up_cnt']}** • 🔴 DOWN: **{row['down_cnt']}**", inline=True)
    embed.add_field(name="Hiệu năng", value=f"Uptime: **{uptime}** • TB: **{int(row['avg_ms']) if row['avg_ms'] else '-'}ms**", inline=True)
    await interaction.response.send_message(embed=embed)


bot.tree.add_command(job_group)


if __name__ == "__main__":
    token = os.getenv("DISCORD_TOKEN", "").strip()
    if not token or token == "your_discord_bot_token_here":
        print("❌ Thiếu DISCORD_TOKEN trong .env")
        sys.exit(1)
    try:
        asyncio.run(bot.start(token))
    except KeyboardInterrupt:
        print("\n[System] Đã tắt bot.")
