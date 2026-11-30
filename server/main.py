# 基金看盘后端：FastAPI -> 免费行情源（无 key）
# A股/港股/ETF：腾讯 ifzq（日/周/月K、分钟K、分时），web. 子域与裸域互为备份，WAF 风控时自动切换
# 美股：日/周/月K 走新浪全历史（不复权）+ 腾讯实时报价补当日活动K线；分时走东财 trends2（上游限流时返回提示）
# 注：腾讯 WAF 会不定时挑战 ifzq 的某个子域（返回 501 JS验证页），故请求层做双域回退
import asyncio
import base64
import datetime
import hashlib
import hmac
import json
import math
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import quote, urlsplit, urlunsplit

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
# 起子进程时藏掉控制台黑窗：参数只在 Windows 存在，POSIX 上传了会直接抛 ValueError
_NO_WINDOW = {"creationflags": 0x08000000} if sys.platform == "win32" else {}
# ifzq 双域：web. 与裸域内容一致，谁被 WAF 挑战就切另一个（pref 记住当前可用域）
IFZQ_HOSTS = ("web.ifzq.gtimg.cn", "ifzq.gtimg.cn")
# 第三通道：腾讯网页端 proxy.finance.qq.com/ifzqgtimg。它与 ifzq 共用同一套行情数据，但 WAF 规则独立：
# ifzq 两个域同时返回 501 JS 挑战页时它通常仍可用，返回结构与 fqkline/mkline 完全一致，路径前缀加 /ifzqgtimg 即可
PROXY_HOST = "proxy.finance.qq.com"
_chan = {"i": 0}  # 上次取数成功的通道下标（0/1=ifzq 双域，2=proxy）：命中后优先复用，避免每轮先撞已失效的通道
WEB = "https://web.ifzq.gtimg.cn/appstock/app"  # minute（分时）
BARE = "https://web.ifzq.gtimg.cn/appstock/app"  # fqkline（日/周/月K） / mkline（分钟K）
EM_SUGGEST = "https://searchapi.eastmoney.com/api/suggest/get"  # 东财搜索
EM_KLINE = "https://push2his.eastmoney.com/api/qt/stock/kline/get"  # 东财日/分钟K：ifzq 全域被 WAF 挑战时的兜底源
EM_US_SECIDS = ("105.", "106.", "107.")  # 东财美股市场号：105 纳斯达克 / 106 纽交所 / 107 美交所（DULL、GLLD 都在 107）
EM_SECID = {"sh": "1.", "sz": "0.", "hk": "116."}  # 东财市场号：沪/深/港（us 走独立链路）
EM_TOKEN = "D43BF722C8E33BDC906FB84D85E326E8"  # 东财网页端公开 token
QT = "https://qt.gtimg.cn/q="  # 腾讯实时报价（GBK文本），美股补当日活动K线用
SINA_US_DAILY = "https://stock.finance.sina.com.cn/usstock/api/jsonp_v2.php/var%20_t=/US_MinKService.getDailyK"  # 新浪美股日K全历史（不复权）
# 新浪美股分钟K（不复权）独走此源：腾讯 mkline 不接受 us 代码（返回 param error），东财 push2his 又被 CDN 掐 Python 客户端。
# type=分钟粒度，一次固定返回最近约 1023 根，时间戳为美东交易所时间（09:30~16:00）
SINA_US_MINK = "https://stock.finance.sina.com.cn/usstock/api/jsonp_v2.php/var%20_t=/US_MinKService.getMinK"
# type=1（1 分钟）：实测 sin a 一次给 1023 根 ≈ 最近 2.6 个交易日（美股每天约 391 根）
US_MIN_TYPE = {"m1": 1, "m5": 5, "m15": 15, "m30": 30, "m60": 60}
US_DAILY_TIMEOUT = 40  # 秒：新浪美股日K一次给全历史（约 400KB），冷缓存实测 9s+，不能用默认 15s
EM_TRENDS = "https://push2his.eastmoney.com/api/qt/stock/trends2/get"  # 东财分时（美股）
SINA_A_KLINE = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"  # 新浪A股K线兜底（不复权）
SINA_HK_KLINE = "https://finance.sina.com.cn/stock/hkstock/{}/klc2_kl.js"  # 新浪港股全历史日K（K2 加密格式，node 解密，不复权）
# 新浪港股分时（1分钟粒度，一次给最近 5 个交易日）：港股分钟K在腾讯 mkline（param error）与东财
# push2his（本机 000 / push2 返回 dktotal=0）都拿不到，只能由这份 1 分钟数据本地聚合成 m5/m15/m30/m60
SINA_HK_MIN = "https://quotes.sina.cn/hk/api/openapi.php/HK_MinlineService.getMinline?symbol={}"
# 腾讯港股多日分时（同为最近 5 个交易日、每天 332 点，但当日收盘后比新浪先补齐）：新浪分时失败时顶替
TENCENT_HK_DAY = "https://web.ifzq.gtimg.cn/appstock/app/day/query?code=hk{}"
# 港股 1 分钟归档库：上游所有免费源（新浪分时/腾讯多日分时）都只给最近 5 个交易日，港股分钟K 想画出
# 和 A 股一样长的历史只能靠本地逐日累积——每跑一天归档多一天，m5/m15/m30/m60 的根数随之增长
HK_MIN_DB = Path(__file__).resolve().parent / "hkmin.db"
# 每个交易日聚合出的根数（港股 09:30~12:00 / 13:00~16:00 两段各按间隔分桶）：m5 66 / m15 22 / m30 11 / m60 6；
# m1 不聚合，直接取上游 1 分钟点，每天 332 点（09:30 首点 + 每分钟一桶）
HK_BARS_PER_DAY = {"m1": 332, "m5": 66, "m15": 22, "m30": 11, "m60": 6}
HK_MIN_KEEP = 420  # 每标的保留交易日上限：m60 每天 6 根，420 天 ≈ 2500 根，远超 424 根预热需求
DAY_PERIODS = {"day", "week", "month"}
# m1：A股走腾讯 mkline（cnt=800 实测正常返回 800 根，约 3.3 个交易日）；美股走新浪 type=1；港股取上游 1 分钟点不聚合
MIN_PERIODS = {"m1", "m5", "m15", "m30", "m60"}
TS_FMT = "%Y-%m-%d %H:%M"  # 订单时间戳统一成定长格式，SQL 里 ORDER BY ts 字典序即时间序

# ---------- 卡片列表持久化：SQLite（前端增/删/排序/周期变化均整体回写） ----------
DB_PATH = Path(__file__).resolve().parent / "cards.db"
# 跨设备同步：业务表整体导出成 JSON 快照放 data/ 目录跟代码一起走，换机器后 git pull + POST /api/import 即还原
DATA_FILE = DB_PATH.parent.parent / "data" / "fund-data.json"
SYNC_TABLES = ("cards", "cards_live", "orders", "orders_live", "orders_audit", "account", "prefs",
               "promo", "drawings", "backtests", "recent_sym", "push_rules", "push_sent",
               "push_points", "strategies")
# 策略买卖点快照表的 DDL：放在这里是因为 _init_db（进程启动即执行）就要建它，
# 不能等文件后半的推送函数定义完再建
PUSH_POINTS_DDL = ("CREATE TABLE IF NOT EXISTS push_points ("
                   "id INTEGER PRIMARY KEY AUTOINCREMENT, rule_id INTEGER NOT NULL, "
                   "cond TEXT NOT NULL, mode TEXT NOT NULL, p TEXT NOT NULL, "
                   "pair_a TEXT NOT NULL, pair_b TEXT NOT NULL, label TEXT NOT NULL DEFAULT '', "
                   "start_day TEXT NOT NULL DEFAULT '', end_day TEXT NOT NULL DEFAULT '', "
                   "src TEXT NOT NULL DEFAULT '', point_at TEXT NOT NULL, "
                   "side TEXT NOT NULL, leg TEXT NOT NULL DEFAULT '', sym TEXT NOT NULL, "
                   "price REAL NOT NULL DEFAULT 0, qty REAL NOT NULL DEFAULT 0, "
                   "amount REAL NOT NULL DEFAULT 0, note TEXT NOT NULL DEFAULT '', "
                   "created TEXT NOT NULL, updated TEXT NOT NULL, "
                   "UNIQUE(rule_id, cond, point_at, side, leg))")
# ---------- 策略表：三档买卖规则的唯一事实源 ----------
# 页面三个按钮、/api/backtest、提醒扫描与重算四处都从这张表取规则执行，不再各自读模块级 SR_* 常量，
# 避免「页面一套、提醒一套」的口径分叉（用户口径：策略本身固定，随时可切的只有标的与时间范围）。
# SR_* 常量退化为建表/兜底默认值，改规则一律改表里这一行，代码不再各写一份。
STRATEGIES_DDL = ("CREATE TABLE IF NOT EXISTS strategies ("
                  "id TEXT PRIMARY KEY, name TEXT NOT NULL, engine TEXT NOT NULL, "
                  "capital_mode TEXT NOT NULL, each REAL NOT NULL DEFAULT 10000, "
                  "ma_fast INTEGER NOT NULL DEFAULT 5, ma_slow INTEGER NOT NULL DEFAULT 85, "
                  "ma_mid INTEGER NOT NULL DEFAULT 20, ma3 INTEGER NOT NULL DEFAULT 3, "
                  "buy_close_gt_fast INTEGER NOT NULL DEFAULT 0, buy_close_gt_mid INTEGER NOT NULL DEFAULT 0, "
                  "buy_body_gt_slow INTEGER NOT NULL DEFAULT 0, buy_box_up INTEGER NOT NULL DEFAULT 0, "
                  "buy_ma3_up INTEGER NOT NULL DEFAULT 0, buy_top_up INTEGER NOT NULL DEFAULT 0, "
                  "sell_below_mid INTEGER NOT NULL DEFAULT 0, sell_below_slow INTEGER NOT NULL DEFAULT 0, "
                  "sell_box_dn INTEGER NOT NULL DEFAULT 0, sell_bear_box INTEGER NOT NULL DEFAULT 0, "
                  "sell_top_dn INTEGER NOT NULL DEFAULT 0, cost REAL NOT NULL DEFAULT 0.0005, "
                  # 份额比例（表里写清楚每次买卖多少）：buy_pct=每次买入用掉「本次可用额度」的百分比
                  # （可用额度由 capital_mode 决定：all_in=全部可用现金 / each=每笔上限 / half_split=该腿现金），
                  # sell_pct=触发卖出时卖掉持仓的百分比（100=全平）。引擎一律读这两列，不再写死。
                  "buy_pct REAL NOT NULL DEFAULT 100, sell_pct REAL NOT NULL DEFAULT 100, "
                  "on_ INTEGER NOT NULL DEFAULT 1, note TEXT NOT NULL DEFAULT '', updated TEXT NOT NULL)")
# 三档种子：数值与改造前各引擎里写死的开关逐项一致，保证换成表驱动后回测数字不变。
# engine: pair=bt_run_pair（full/batch 共用，只换资金口径）、pair_half=bt_run_pair_half（双账户各半）
# capital_mode: all_in=一次打满全部可用现金 / each=每根 each 元逐根加仓 / half_split=每腿各半本金一次打满
SEED_STRATEGIES = [
    ("full", "全额&趋势安全", "pair", "all_in", 10000.0, 5, 85, 20, 3, 1, 1, 1, 1, 0, 0, 1, 1, 1, 1, 0, 100.0, 100.0,
     "买入：MA5>MA85、实体底>MA85、收盘>MA5、收盘>MA20、箱体顶底双抬；"
     "买入份额：可用现金 100%（一次打满全部本金）；"
     "卖出四选一：收盘破MA20、破MA85、箱体顶底双降、阴线破上一根实体下1/5且MA3下行；"
     "卖出份额：持仓 100%（全平）"),
    ("batch", "分批&止损反手&安全", "pair", "each", 10000.0, 5, 85, 20, 3, 1, 1, 1, 1, 0, 0, 1, 1, 1, 0, 0, 100.0, 100.0,
     "买入同全额档五道门禁；"
     "买入份额：每根买满该笔额度（each=1万，即 100% 额度；趋势没坏就逐根加仓）；"
     "卖出三选一：收盘破MA20、破MA85、箱体顶底双降；卖出份额：持仓 100%（全平）"),
    ("half", "半额&止损反手&风险", "pair_half", "half_split", 10000.0, 5, 85, 20, 3, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 1, 100.0, 100.0,
     "本金对半拆两腿各自独立（每腿 50%）；"
     "买入：MA3上行且当根实体顶>前一根实体顶（不看MA5/MA20/MA85）；"
     "买入份额：该腿可用现金 100%（一次打满该腿半份本金）；"
     "卖出：当根实体顶不再抬高；卖出份额：该腿持仓 100%（全平）"),
]
STRATEGY_COLS = ("id", "name", "engine", "capital_mode", "each", "ma_fast", "ma_slow", "ma_mid",
                 "ma3", "buy_close_gt_fast", "buy_close_gt_mid", "buy_body_gt_slow", "buy_box_up",
                 "buy_ma3_up", "buy_top_up", "sell_below_mid", "sell_below_slow", "sell_box_dn",
                 "sell_bear_box", "sell_top_dn", "buy_pct", "sell_pct", "note")
# 首次建库时的种子自选股（BK1134 算力概念是东财板块指数，腾讯源无对应代码，未收入）
SEED_CARDS = [
    ("sh508060", "南方万国数据REIT"), ("sz159583", "通信ETF"), ("sh000990", "全指消费"),
    ("hk07552", "南方两倍纳指"), ("sh588810", "科创芯片ETF"), ("sz159153", "消费电子ETF"),
    ("sh501018", "南方原油LOF"), ("sz159713", "稀土ETF"), ("sh588130", "科创医药ETF"),
    ("sz159206", "卫星ETF"), ("sh588730", "科创AI ETF"), ("sh518880", "黄金ETF"),
    ("sz002756", "永兴材料"), ("sz159755", "电池ETF"), ("sz159326", "电网设备ETF"),
    ("sz159267", "航天ETF"), ("sz159865", "养殖ETF"), ("sh512560", "军工ETF"),
    ("sh588940", "科创50ETF"), ("sh560850", "信创ETF"), ("sh588170", "科创半导体ETF"),
    ("sz159870", "化工ETF"), ("sh513310", "中韩半导体ETF"), ("sh513500", "标普500ETF"),
    ("usSOXL", "三倍做多半导体"), ("sz159981", "能源化工ETF"), ("sh512220", "煤炭ETF"),
    ("sh513010", "恒生科技ETF"), ("sh510580", "中证500ETF"), ("sz159527", "云计算ETF"),
    ("sz161226", "国投白银LOF"), ("sh562500", "机器人ETF"), ("sh512820", "银行ETF"),
    ("sz159869", "游戏ETF"), ("sh560990", "证券ETF"), ("sz159663", "机床ETF"),
    ("sz159512", "汽车ETF"),
]


def _conn():
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    return con


def _init_db():
    con = _conn()
    has = con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='cards'").fetchone()
    if not has:  # 只在首次建库时灌种子；此后即使用户清空全部卡片也不再重建
        with con:
            con.execute("CREATE TABLE cards (pos INTEGER NOT NULL, symbol TEXT PRIMARY KEY, "
                        "name TEXT NOT NULL, period TEXT NOT NULL DEFAULT 'day')")
            con.executemany("INSERT INTO cards (pos, symbol, name, period) VALUES (?, ?, ?, ?)",
                            [(i, s, n, "day") for i, (s, n) in enumerate(SEED_CARDS)])
    ohas = con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='orders'").fetchone()
    if not ohas:  # 交易流水表：唯一事实源，持仓/收益/可卖全部由 _replay 重演推导，不落任何派生值
        with con:
            con.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, "
                        "name TEXT NOT NULL, side TEXT NOT NULL CHECK(side IN ('buy','sell')), "
                        "price REAL NOT NULL CHECK(price > 0), qty REAL NOT NULL CHECK(qty > 0), "
                        "ts TEXT NOT NULL)")
            # 迁移：旧 holdings 表的持仓转成一周前的买入流水（自然过 T+1，页面数字与迁移前一致），随后废弃该表
            if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='holdings'").fetchone():
                past = (datetime.datetime.now() - datetime.timedelta(days=7)).strftime(TS_FMT)
                old = con.execute("SELECT symbol, shares, cost FROM holdings").fetchall()
                for r in old:
                    c = con.execute("SELECT name FROM cards WHERE symbol=?", (r["symbol"],)).fetchone()
                    con.execute("INSERT INTO orders (symbol, name, side, price, qty, ts) "
                                "VALUES (?, ?, 'buy', ?, ?, ?)",
                                (r["symbol"], c["name"] if c else r["symbol"], r["cost"], r["shares"], past))
                con.execute("DROP TABLE holdings")
    # 实时跟随仓（live）：表名一律加 _live 后缀，结构与历史模拟仓完全一致。
    # cards_live 只在首次建表时从当前 cards 复制一份（此后两页各自独立增删改，互不同步）；orders_live 建空表
    chas = con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='cards_live'").fetchone()
    if not chas:
        with con:
            con.execute("CREATE TABLE cards_live (pos INTEGER NOT NULL, symbol TEXT PRIMARY KEY, "
                        "name TEXT NOT NULL, period TEXT NOT NULL DEFAULT 'day')")
            con.execute("INSERT INTO cards_live (pos, symbol, name, period) "
                        "SELECT pos, symbol, name, period FROM cards ORDER BY pos")
    ohas2 = con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='orders_live'").fetchone()
    if not ohas2:
        with con:
            con.execute("CREATE TABLE orders_live (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, "
                        "name TEXT NOT NULL, side TEXT NOT NULL CHECK(side IN ('buy','sell')), "
                        "price REAL NOT NULL CHECK(price > 0), qty REAL NOT NULL CHECK(qty > 0), "
                        "ts TEXT NOT NULL)")
    # 迁移：cards/cards_live 补 pair 列（配对标的代码）——非空时前端把该卡渲染成上下双图：
    # 上=本卡标的、下=pair 标的，两图共用一根横轴与一个缩放条；空串=普通单标的卡
    for t in ("cards", "cards_live"):
        if "pair" not in [r["name"] for r in con.execute(f"PRAGMA table_info({t})")]:
            with con:
                con.execute(f"ALTER TABLE {t} ADD COLUMN pair TEXT NOT NULL DEFAULT ''")
    # 界面偏好表（key-value）：所在页/日期筛选等跨浏览器共享的 UI 偏好，跟库走不跟某个浏览器的 localStorage 走
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='prefs'").fetchone():
        with con:
            con.execute("CREATE TABLE prefs (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    # 订单写操作审计：每一笔新增/删除都落一行（时间/来源/参数），用于事后回答“这单是谁、什么时候写进来的”。
    # 起因：2026-11-13 晚一批脚本事后无法从库内字段回溯来源，只能靠残留脚本推断
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='orders_audit'").fetchone():
        with con:
            con.execute("CREATE TABLE orders_audit (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, "
                        "action TEXT NOT NULL, scope TEXT, detail TEXT, ip TEXT, ua TEXT, result TEXT)")
    # 最近搜过的标的：筛选框聚焦时直接列出来供点选；两个框共用一份，按最近一次选中时间倒序
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='recent_sym'").fetchone():
        with con:
            con.execute("CREATE TABLE recent_sym (symbol TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT '', "
                        "ts TEXT NOT NULL)")
    # 买入次日卡片前置的每日游标：scope(hist/live) -> 上次执行日 YYYY-MM-DD
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='promo'").fetchone():
        with con:
            con.execute("CREATE TABLE promo (scope TEXT PRIMARY KEY, last_date TEXT NOT NULL)")
    # 迁移：orders/orders_live 补 created_at 列（真实下单时刻，与业务 ts 分离）——买入次日前置锚它判定，
    # hist 回放给历史日期的单也按实际操作的第二天前置；存量为 '' 不追溯
    for t in ("orders", "orders_live"):
        if "created_at" not in [r["name"] for r in con.execute(f"PRAGMA table_info({t})")]:
            with con:
                con.execute(f"ALTER TABLE {t} ADD COLUMN created_at TEXT NOT NULL DEFAULT ''")
    # 账户表：每个作用域一条本金（历史模拟仓/实时跟随仓各自独立记账）；可用资金不落库，由流水重演推导
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='account'").fetchone():
        with con:
            con.execute("CREATE TABLE account (scope TEXT PRIMARY KEY, capital REAL NOT NULL)")
            con.executemany("INSERT INTO account (scope, capital) VALUES (?, ?)",
                            [("hist", 1000000.0), ("live", 1000000.0)])
    # 画线表：趋势线/水平线按「标的+周期」存，pts 是 JSON 数组 [{x: 类目时间, y: 价格}]；两页共用同一份线
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='drawings'").fetchone():
        with con:
            con.execute("CREATE TABLE drawings (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, "
                        "period TEXT NOT NULL DEFAULT 'day', kind TEXT NOT NULL CHECK(kind IN ('trend','h')), "
                        "pts TEXT NOT NULL, created TEXT NOT NULL)")
    # 回测记录表：一次回测存一条快照（payload 为 /api/backtest 返回的 K线/均线/成交/资金曲线/统计 JSON）。
    # 只服务「回测记录」展示，与 orders/orders_live 无关；同参数重复回测覆盖同一条，避免刷出一堆重复记录
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='backtests'").fetchone():
        with con:
            con.execute("CREATE TABLE backtests (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, "
                        "name TEXT NOT NULL, start TEXT NOT NULL DEFAULT '', end TEXT NOT NULL DEFAULT '', "
                        "capital REAL NOT NULL, each REAL NOT NULL, tf TEXT NOT NULL DEFAULT 'day', "
                        "created TEXT NOT NULL, payload TEXT NOT NULL)")
            con.execute("CREATE INDEX idx_backtests_key ON backtests (symbol, start, end, capital, each, tf)")
    else:
        # 老库补列：tf=策略类型（day=日k占Ma3 / m60=1小时k占Ma3），历史记录一律回填 day
        if "tf" not in [r[1] for r in con.execute("PRAGMA table_info(backtests)").fetchall()]:
            with con:
                con.execute("ALTER TABLE backtests ADD COLUMN tf TEXT NOT NULL DEFAULT 'day'")
    # 策略买卖点快照表：启动即建（幂等），避免懒建在事务回滚时留下「已就绪」的假标记
    with con:
        con.execute(PUSH_POINTS_DDL)
    # 策略规则表：三档规则唯一事实源。缺失行按 id 补种，已有行不覆盖（用户改过的规则不被启动冲掉）
    with con:
        con.execute(STRATEGIES_DDL)
        # 老库补列（幂等）：份额比例 buy_pct/sell_pct——表里写清每次买入用掉多少额度、卖出卖掉多少持仓，
        # 已有行默认 100%（买入打满额度 / 卖出全平），与改造前引擎写死的行为一致
        _scols = [r[1] for r in con.execute("PRAGMA table_info(strategies)").fetchall()]
        for _col in ("buy_pct", "sell_pct"):
            if _col not in _scols:
                con.execute(f"ALTER TABLE strategies ADD COLUMN {_col} REAL NOT NULL DEFAULT 100")
        now_s = datetime.datetime.now().strftime(TS_FMT)
        for row in SEED_STRATEGIES:
            con.execute("INSERT OR IGNORE INTO strategies (" + ", ".join(STRATEGY_COLS) + ", updated) "
                        "VALUES (" + ", ".join(["?"] * (len(STRATEGY_COLS) + 1)) + ")", row + (now_s,))
        # note 文案是代码生成的口径说明：旧行里还没有「份额」说明时用新种子覆盖（判据是缺关键词，不覆盖手写内容）
        for row in SEED_STRATEGIES:
            con.execute("UPDATE strategies SET note=? WHERE id=? AND instr(note, '份额')=0",
                        (row[STRATEGY_COLS.index("note")], row[0]))
    con.close()


_init_db()


# ---------- 策略规则表：读取与展示（三档规则的唯一事实源） ----------
def _strategy_get(sid):
    # 按 id 取一行规则；库里没有就返回 None，调用方退回模块级 SR_* 常量兜底
    con = _conn()
    try:
        r = con.execute("SELECT * FROM strategies WHERE id=?", (str(sid or ""),)).fetchone()
    finally:
        con.close()
    return dict(r) if r else None


def _strategy_list():
    con = _conn()
    try:
        return [dict(r) for r in con.execute("SELECT * FROM strategies ORDER BY rowid").fetchall()]
    finally:
        con.close()


def _strat_on(st, key, default=False):
    # 表里的布尔开关都是 0/1 整数：缺行/缺列时用代码里的默认值，避免表没建好就整个策略失效
    if not st or st.get(key) is None:
        return default
    return bool(int(st.get(key)))


def _strat_num(st, key, default):
    if not st or st.get(key) is None:
        return default
    return st.get(key)


# ---------- 页面作用域：hist=历史模拟仓（原表），live=实时跟随仓（表名加 _live 后缀） ----------
def _tbl(scope, kind):
    return f"{kind}_live" if scope == "live" else kind  # kind: cards / orders；白名单映射防注入


# ---------- 流水重演引擎：orders 是唯一事实源，持仓/每笔卖出收益/可卖数量全由此推导 ----------
def _is_t0(sym):
    return sym.startswith(("hk", "us"))  # 港美股豁免 T+1；A股（sh/sz）当日买入次日可卖


def _norm_ts(raw):
    # 容忍 2026-09-27[ 10:30[:00]] / 2026/09/27 / 2026-09-27T10:30 等写法，统一成 TS_FMT
    s = str(raw or "").strip().replace("/", "-").replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.datetime.strptime(s, fmt).strftime(TS_FMT)
        except ValueError:
            pass
    return None


def _norm_asof(as_of):
    # 视点参数规范化：接受 YYYY-MM-DD（补成当天 23:59 含全天）或完整 YYYY-MM-DD HH:MM；空=当前全量。
    # orders/holdings/account 三个接口共用，保证各处回放口径一致
    a = (as_of or "").strip().replace("/", "-")
    if a and len(a) == 10:
        a += " 23:59"
    return a or None


def _replay(con, exclude_id=None, scope="hist", as_of=None, splits=None, defer_today_sell=False, conflict_list=None):
    """按 (ts, id) 全量重演流水。返回 (pos, realized, conflict)：
    pos = symbol -> {shares, cost(移动加权均价), bought_today(当日买入的A股份额), sold_today(当日卖出份额),
    buy_ts(建仓首笔买入时间), name}；
    realized = 卖出单id -> 该笔已实现收益 (卖出价-当时均价)*数量；
    conflict = 重演中第一笔卖超的记录（正常数据恒为 None，仅删除预检时出现）。
    as_of 为空时按「现在」截断（晚于现在的流水视为尚未生效，不参与重演）；
    as_of（"YYYY-MM-DD HH:MM"）非空时只重演该时点前的流水——历史回放视点：
    回看某日时之后下的单不出现；T+1 的「当日买入」同样按 as_of 的日期判定，回放出的可卖数与当时一致。
    defer_today_sell（显示口径）：视点日（as_of 当天/实时仓的今天）的卖出「次日生效」——不扣份额、
    不计已实现收益，收益下个截止日才体现（基金赎回 T+1 到账式）；仅展示端（holdings/orders/account）开启，
    卖出校验与可卖数不受影响（当日卖出仍占用可卖，不能重复卖），清仓沉底照旧次日触发
    splits（symbol -> [(生效日"YYYY-MM-DD", 数量倍数)]，按生效日升序）：合股/分股事件——重演跨过
    生效日时把该标的持仓换到新股本基准（合股 m<1：shares×m、成本×1/m、市值不变），生效日晚于
    视点的不应用（回放合股前的视点仍是旧股本口径）；流水单的价/量按各自业务时点的基准执行，
    事件只做两段基准间的桥接，总市值跨事件自然连续。缺省 None 不做换算（A股/港股恒空）"""
    sql = f"SELECT id, symbol, name, side, price, qty, ts FROM {_tbl(scope, 'orders')}"
    # 截断口径：有视点按视点截断，无视点按「现在」——预填的未来单不能提前占用份额，
    # 否则它之后的正常卖出会被判成「当时超卖」而遭拒
    cut = as_of or datetime.datetime.now().strftime(TS_FMT)
    conds, args = ["ts <= ?"], [cut]
    if exclude_id is not None:
        conds.append("id != ?")
        args.append(exclude_id)
    if conds:
        sql += " WHERE " + " AND ".join(conds)
    rows = con.execute(sql + " ORDER BY ts, id", tuple(args)).fetchall()
    today = (as_of or datetime.datetime.now().strftime(TS_FMT))[:10]
    pos, realized, conflict = {}, {}, None
    evcur = {}  # symbol -> 已消费到第几个事件（事件与流水都按时间升序，游标单调推进）

    def _drain(sym, day, p):
        # 把生效日不晚于 day 的事件应用到持仓 p（清仓态数值全 0，换算无副作用）
        evs = (splits or {}).get(sym)
        if not evs:
            return
        i = evcur.get(sym, 0)
        while i < len(evs) and evs[i][0] <= day:
            m = evs[i][1]
            p["shares"] *= m
            p["cost"] /= m
            p["bought_today"] *= m
            p["sold_today"] *= m
            i += 1
        evcur[sym] = i

    for r in rows:
        p = pos.setdefault(r["symbol"], {"shares": 0.0, "cost": 0.0, "bought_today": 0.0, "sold_today": 0.0, "buy_ts": None, "name": r["name"]})
        p["name"] = r["name"]
        _drain(r["symbol"], r["ts"][:10], p)  # 该笔业务日之前生效的合股/分股先换基准（截断流水 ts≤as_of，日期天然不超前）
        if r["side"] == "buy":
            if p["shares"] <= 1e-9:  # 建仓（含清仓后重建）记该笔时间；加仓保持首笔买入时间（「最后一次买入」仅在前端展示层从 orders 派生，不改本口径）
                p["buy_ts"] = r["ts"]
            total = p["cost"] * p["shares"] + r["price"] * r["qty"]
            p["shares"] += r["qty"]
            p["cost"] = total / p["shares"]
            if not _is_t0(r["symbol"]) and r["ts"][:10] == today:
                p["bought_today"] += r["qty"]  # A股当日买入份额锁定到明日（T+1）
        else:
            if defer_today_sell and r["ts"][:10] == today:
                p["sold_today"] += r["qty"]  # 视点日的卖出次日才生效：份额与已实现收益都不动，仅记当日已卖（可卖仍要扣）
                continue
            avail = p["shares"] if _is_t0(r["symbol"]) else p["shares"] - p["bought_today"]
            if r["qty"] > avail + 1e-9:
                # 卖超坏账（历史遗留/直接改库/重复录入）：只登记冲突供删除与插单预检点名，绝不 break。
                # 早先的中断会让该笔之后所有标的的流水整体不参与重演，表现为「某天之后整屏持仓/收益凭空消失」
                # （一笔坏账拖垮全部标的的假故障）。该笔按无效单跳过：不扣份额、不计已实现，后续流水照常重演
                if conflict is None:
                    conflict = dict(r)
                if conflict_list is not None:
                    conflict_list.append(dict(r))  # 调用方传 list 即可拿全量冲突，做「删前/插前 vs 之后」的新增比对
                continue
            realized[r["id"]] = (r["price"] - p["cost"]) * r["qty"]
            p["shares"] -= r["qty"]
            if p["shares"] <= 1e-9:  # 清仓：均价、当日买入与买入时间一并归零
                p["shares"] = p["cost"] = p["bought_today"] = p["sold_today"] = 0.0
                p["buy_ts"] = None
    for sym, p in pos.items():
        _drain(sym, today, p)  # 尾部事件：买入后到视点日之间无流水也要换算（7-10买入、7-15合股、视点7-16）
    return pos, realized, conflict


def _promote_bought_cards(con, scope, as_of=None):
    """买入后卡片前置、清仓沉底，两视图口径分叉：
    hist（历史模拟仓）视点驱动：模拟仓的买卖业务时间就是筛选截止日，与真实时钟无关——「买入后的第二天」
    按回放轴判定（视点日晚于最后买入日）。每次取卡把仍持仓(_replay as_of 截断)且 last_buy 日期 < 视点日的
    卡整体提到最前，按 last_buy DESC, first_buy ASC, last_id ASC（与抽屉建仓序一致，抽屉第一的持仓卡即首页第一张）；
    视点未过买入日的不前置（当天买的不动）。清仓沉底与前置对称：有流水、视点重演已无持仓、且视点前最后一笔
    流水早于视点日（即前一(及更早)日卖掉清仓，当天卖的不动）的卡挪到列表末尾。promo 表 hist 行存
    「v2|上次重排的视点串」做视点内幂等：同一视点重复取卡不重排，用户手动拖拽的顺序不被覆盖；切换视点
    （推进/回拨日期）才重算；旧格式游标（无 v2| 前缀）视为未跑过，升级后该视点首次取卡即按新口径重排一次。
    hist 无视点不触发。
    live（实时跟随仓）真实时钟驱动：每天首次取卡把「游标日(含)到昨天」created_at（真实下单时刻，锚业务 ts 会永不
    命中）有买入且仍持仓的卡提到最前；昨天及更早清仓（当前无持仓、最后一笔真实下单早于今天，今天清仓的明天沉）
    的卡沉底。游标 promo.last_date 记真实日期，每日幂等一次；昨天没开页面下次打开补前置/补沉底。"""
    if scope == "hist":
        if not as_of:
            return  # 历史仓买卖时间锚筛选截止日，没视点就没有「第二天」，不动 pos
        row = con.execute("SELECT last_date FROM promo WHERE scope='hist'").fetchone()
        cur = row["last_date"][3:] if row and row["last_date"].startswith("v2|") else ""  # 旧游标按未跑过算
        if cur and cur == as_of:
            return  # 该视点已按新口径重排过，幂等跳过
        held = {s for s, p in _replay(con, scope=scope, as_of=as_of)[0].items() if p["shares"] > 1e-9}
        rows = con.execute(f"SELECT symbol, MAX(ts) AS last_buy, MIN(ts) AS first_buy, MAX(id) AS last_id "
                           f"FROM {_tbl(scope, 'orders')} WHERE side='buy' GROUP BY symbol "
                           f"HAVING substr(MAX(ts),1,10) < ? "
                           f"ORDER BY last_buy DESC, first_buy ASC, last_id ASC", (as_of[:10],)).fetchall()
        hit = [r["symbol"] for r in rows if r["symbol"] in held]  # 继续持有的才前置
        # 清仓沉底：视点前最后一笔流水早于视点日（当天卖的不动）且视点重演无持仓
        closed = {r["symbol"] for r in con.execute(
            f"SELECT symbol FROM {_tbl(scope, 'orders')} WHERE ts <= ? GROUP BY symbol HAVING MAX(ts) < ?",
            (as_of, as_of[:10])).fetchall() if r["symbol"] not in held}
        if hit or closed:
            cards = [r["symbol"] for r in
                     con.execute(f"SELECT symbol FROM {_tbl(scope, 'cards')} ORDER BY pos").fetchall()]
            hs, ds, cs = set(hit), closed, set(cards)
            # 前置持仓 → 未涉及的卡居中（各自保持原相对顺序）→ 清仓沉底
            ordered = ([s for s in hit if s in cs]
                       + [c for c in cards if c not in hs and c not in ds]
                       + [c for c in cards if c in ds])
            with con:
                con.executemany(f"UPDATE {_tbl(scope, 'cards')} SET pos=? WHERE symbol=?", list(enumerate(ordered)))
        with con:
            con.execute("INSERT OR REPLACE INTO promo (scope, last_date) VALUES ('hist', ?)", ("v2|" + as_of,))
        return
    # ---- live：真实时钟游标 ----
    today = datetime.datetime.now().strftime("%Y-%m-%d")
    row = con.execute("SELECT last_date FROM promo WHERE scope='live'").fetchone()
    last = row["last_date"] if row else ""
    if not last:  # 首次：只建游标，历史买入不触发
        with con:
            con.execute("INSERT OR REPLACE INTO promo (scope, last_date) VALUES ('live', ?)", (today,))
        return
    if last >= today:
        return  # 今天已处理，幂等跳过
    # 区间 [last, today)：定长时刻串与纯日期串的字典序比较即时间比较；存量单 created_at='' 天然不命中
    rows = con.execute(f"SELECT symbol, MAX(created_at) AS last_buy, MIN(ts) AS first_buy, MAX(id) AS last_id "
                       f"FROM {_tbl(scope, 'orders')} "
                       f"WHERE side='buy' AND created_at >= ? AND created_at < ? GROUP BY symbol "
                       f"ORDER BY last_buy DESC, first_buy ASC, last_id ASC",
                       (last, today)).fetchall()
    held = {s for s, p in _replay(con, scope=scope)[0].items() if p["shares"] > 1e-9}
    hit = [r["symbol"] for r in rows if r["symbol"] in held]  # 仍持仓才前置
    # 清仓沉底：最后一笔真实下单早于今天且当前无持仓（今天清仓的明天沉）
    closed = {r["symbol"] for r in con.execute(
        f"SELECT symbol FROM {_tbl(scope, 'orders')} WHERE created_at != '' "
        f"GROUP BY symbol HAVING MAX(created_at) < ?", (today,)).fetchall() if r["symbol"] not in held}
    if hit or closed:
        cards = [r["symbol"] for r in
                 con.execute(f"SELECT symbol FROM {_tbl(scope, 'cards')} ORDER BY pos").fetchall()]
        hs, ds, cs = set(hit), closed, set(cards)
        # 前置持仓 → 未涉及的卡居中 → 清仓沉底（不在自选卡的买入流水自然跳过）
        ordered = ([s for s in hit if s in cs]
                   + [c for c in cards if c not in hs and c not in ds]
                   + [c for c in cards if c in ds])
        with con:
            con.executemany(f"UPDATE {_tbl(scope, 'cards')} SET pos=? WHERE symbol=?", list(enumerate(ordered)))
    with con:
        con.execute("INSERT OR REPLACE INTO promo (scope, last_date) VALUES ('live', ?)", (today,))


app = FastAPI()
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
)


_CACHE = {}
TTL = 30  # 秒：同 URL 30 秒内走内存。防止刷新页面 37 卡并发连击上游触发腾讯 WAF 风控
# 顶部信号条的全量扫描结果：几十只票逐个拉日K，比单次取数贵得多，单独给一份长缓存
HEAT_TTL = 180  # 秒
_HEAT = {"t": 0.0, "d": None}
_HEAT_LOCK = asyncio.Lock()


def _ifzq_urls(url):
    # 候选通道（上次成功的排最前，其余按序兜底）：ifzq 双域是同一套 WAF 策略，会同时被 501 挑战，
    # 故需要 proxy.finance 这条独立通路的兜底，否则一个接口被挑战就整屏 K 线全空
    p = urlsplit(url)
    cands = [urlunsplit((p.scheme, h, p.path, p.query, p.fragment)) for h in IFZQ_HOSTS]
    if p.path.startswith("/appstock/app/"):
        cands.append(urlunsplit(("https", PROXY_HOST, "/ifzqgtimg" + p.path, p.query, p.fragment)))
    i = min(_chan["i"], len(cands) - 1)
    return [cands[i]] + [u for j, u in enumerate(cands) if j != i]


async def get_json(url, referer=None, timeout=15):
    now = time.time()
    hit = _CACHE.get(url)
    if hit and now - hit[0] < TTL:
        return hit[1]
    headers = UA if not referer else {**UA, "Referer": referer}
    urls = _ifzq_urls(url) if "ifzq.gtimg.cn" in url else [url]
    data = None
    # trust_env=False：httpx 默认会读 macOS 系统代理（scutil --proxy），代理内核退出后端口悬空会让
    # 所有行情请求在本地被拒（表现就是「K线全部异常」）。行情源都是直连可达的国内接口，固定不走代理。
    async with httpx.AsyncClient(timeout=timeout, headers=headers, trust_env=False) as cli:
        for u in urls:
            try:
                r = await cli.get(u)
                data = json.loads(r.content.decode("utf-8"))  # 上游是 UTF-8，但 header 不标，得强解
            except Exception:  # 连不上 / 501 挑战页 / 非 JSON 都算该通道不可用
                data = None
                continue
            host = urlsplit(u).netloc
            _chan["i"] = IFZQ_HOSTS.index(host) if host in IFZQ_HOSTS else len(IFZQ_HOSTS)
            break
    if data is None:
        raise HTTPException(502, "上游行情源返回异常（腾讯 ifzq 与 proxy 通道均被 WAF 拦截），请稍等片刻再刷新")
    if len(_CACHE) > 300:
        _CACHE.clear()
    _CACHE[url] = (now, data)
    return data


async def get_text(url, gbk=False, timeout=15):
    # 同 30 秒缓存取原始文本：qt.gtimg.cn 是 GBK，新浪 jsonp 是 UTF-8
    now = time.time()
    hit = _CACHE.get(url)
    if hit and now - hit[0] < TTL:
        return hit[1]
    async with httpx.AsyncClient(timeout=timeout, headers=UA, trust_env=False) as cli:  # 同上：不读系统代理
        r = await cli.get(url)
    data = r.content.decode("gbk", errors="replace") if gbk else r.content.decode("utf-8", errors="replace")
    if len(_CACHE) > 300:
        _CACHE.clear()
    _CACHE[url] = (now, data)
    return data


def _em_secid(symbol):
    return EM_SECID[symbol[:2]] + symbol[2:]


def _curl_json(url, timeout=10):
    # 东财 CDN 按 TLS 指纹掐 Python 客户端（httpx 与标准库 urllib 直连都被断「Server disconnected」，
    # curl/浏览器正常）：借系统自带 curl.exe 直连取数。--noproxy 防环境变量里 VPN 残留的本地代理
    # （http://127.0.0.1:50625，VPN 一关就死）连累；在线程池里跑避免阻塞事件循环
    r = subprocess.run(["curl", "-s", "--noproxy", "*", "-m", str(timeout), "-A", UA["User-Agent"], url],
                       capture_output=True, timeout=timeout + 5,
                       # 后端可能跑在无控制台的分离进程里（pythonw / 分离式拉起），不给这个标志时
                       # 每个 curl 子进程都会在桌面新建一个黑窗闪一下——桌面一闪一闪就是它
                       **_NO_WINDOW)
    return json.loads(r.stdout.decode("utf-8"))


_EM_KLINE_CACHE = {}  # url -> (ts, rows)：同 URL 30 秒内存缓存，口径同 _CACHE


async def em_kline(symbol, period, cnt):
    # 东财K线兜底：ifzq/proxy 全线被 WAF 挑战时降级取数。fqt=1 前复权与腾讯 qfq 口径一致；
    # fields2=f51..f56 字段序（日期,开,收,高,低,量）与腾讯 klines 完全相同，下游零改动。
    # end=20500101+lmt=N 返回最近 N 根（带 beg 会从头数，取不到最新）。
    klt = {"day": 101, "week": 102, "month": 103, "m1": 1, "m5": 5, "m15": 15, "m30": 30, "m60": 60}[period]
    url = (f"{EM_KLINE}?secid={_em_secid(symbol)}&ut={EM_TOKEN}"
           f"&fields1=f1,f2,f3,f4,f5,f6&fields2=f51,f52,f53,f54,f55,f56"
           f"&klt={klt}&fqt=1&end=20500101&lmt={cnt}")
    now = time.time()
    hit = _EM_KLINE_CACHE.get(url)
    if hit and now - hit[0] < TTL:
        ks = hit[1]
    else:
        try:
            d = await asyncio.to_thread(_curl_json, url)
        except Exception:
            raise HTTPException(502, "东财K线兜底源也返回异常，请稍后重试")
        ks = ((d.get("data") or {}).get("klines")) or []
        if len(_EM_KLINE_CACHE) > 300:
            _EM_KLINE_CACHE.clear()
        _EM_KLINE_CACHE[url] = (now, ks)
    rows = []
    for s in ks:
        p = s.split(",")
        if len(p[0]) > 10:  # 分钟K时间戳 "2026-10-28 14:50" → "202610281450"，对齐腾讯 12 位紧凑串口径
            p[0] = p[0].replace("-", "").replace(" ", "").replace(":", "")
        rows.append(p)
    return rows


_US_SECID_CACHE = {}  # symbol -> 东财市场号前缀：探测成功一次就记住，后续别再撞另外两个


def _us_dst_on(dt):
    # 美东是否在夏令时（入参是美东当地 naive 时间）：3 月第二个周日 02:00 ~ 11 月第一个周日 02:00
    def nth_sun(y, m, k):
        d = datetime.date(y, m, 1)
        return d + datetime.timedelta(days=(6 - d.weekday()) % 7 + 7 * (k - 1))
    start = datetime.datetime.combine(nth_sun(dt.year, 3, 2), datetime.time(2))
    end = datetime.datetime.combine(nth_sun(dt.year, 11, 1), datetime.time(2))
    return start <= dt < end


def _us_east_serial(bj):
    # 东财分钟K时间戳是北京时间：换算成美东再压成 12 位紧凑串，与新浪源（美东 09:30~16:00）落在同一时间轴。
    # 北京 = UTC+8；美东夏令时 UTC-4（差 12h）、冬令时 UTC-5（差 13h）
    try:
        dt = datetime.datetime.strptime(str(bj)[:16], "%Y-%m-%d %H:%M")
    except ValueError:
        return ""
    east = dt - datetime.timedelta(hours=13)
    if _us_dst_on(east):
        east = dt - datetime.timedelta(hours=12)
    return east.strftime("%Y%m%d%H%M")


async def em_us_min_rows(symbol, period):
    # 东财美股分钟K：免费源里唯一对 usDULL 这类冷门反向 ETN 也逐桶出全的通道（新浪只给有成交的时段，一天才 4~8 根）。
    # 不复权（fqt=0，与新浪 getMinK 同口径）；东财按市场号分 105/106/107，未知代码逐个探测一次后缓存
    klt = {"m1": 1, "m5": 5, "m15": 15, "m30": 30, "m60": 60}.get(period)
    if not klt:
        raise HTTPException(400, "东财源不支持该周期")
    code = symbol[2:]
    pref = _US_SECID_CACHE.get(symbol)
    why = ""  # 逐市场号探测的失败原因：连不上和「该源没这只票」要分开报，否则一律说成代码有误会误导排障
    for pfx in ([pref] if pref else list(EM_US_SECIDS)):
        url = (f"{EM_KLINE}?secid={pfx}{code}&ut={EM_TOKEN}"
               f"&fields1=f1,f2,f3,f4,f5,f6&fields2=f51,f52,f53,f54,f55,f56"
               f"&klt={klt}&fqt=0&end=20500101&lmt=1000")
        try:
            d = await asyncio.to_thread(_curl_json, url)  # 东财掐 Python 客户端，只能借系统 curl
        except Exception as e:
            # curl 返回体为空/被掐断时 json.loads 抛 ValueError、超时抛 TimeoutExpired：都属网络层失败
            why = f"网络连接被断开或超时（{type(e).__name__}）" if isinstance(
                e, (ValueError, subprocess.TimeoutExpired)) else f"请求异常（{type(e).__name__}）"
            continue
        ks = ((d.get("data") or {}).get("klines")) or []
        if not ks:
            why = "上游未收录该代码/该周期"
            continue
        _US_SECID_CACHE[symbol] = pfx
        rows = []
        for item in ks:
            f = item.split(",")
            if len(f) < 6:
                continue
            t = _us_east_serial(f[0])
            if not t:
                continue
            rows.append([t, f[1], f[2], f[3], f[4], f[5]])  # 与新浪一致：[时间,开,收,高,低,量]
        if rows:
            return rows
    raise HTTPException(502, why or "东财源没有该美股代码的分钟K（代码有误或该源未收录）")


async def sina_kline(symbol, period, cnt):
    # 新浪A股K线（末级兜底，仅 sh/sz）：腾讯被 WAF 挑战 + 东财限流时仍能出图。
    # 注意新浪是不复权价，除权日附近历史K线与腾讯/东财的前复权口径会有差异（服务恢复即回到主源）
    # 周/月K用日K粒度取数后本地聚合（口径同美股 resample）
    # 新浪最小粒度是 5 分钟（scale 传 1 拿不到 1 分钟数据），m1 档没有这道兜底，直接报错让上游链换源
    if period == "m1":
        raise HTTPException(502, "新浪K线兜底源不支持 1 分钟粒度")
    scale = {"day": 240, "week": 240, "month": 240, "m5": 5, "m15": 15, "m30": 30, "m60": 60}[period]
    txt = await get_text(f"{SINA_A_KLINE}?symbol={symbol}&scale={scale}&ma=no&datalen={cnt}")
    try:
        arr = json.loads(txt)
        rows = []
        for r in arr:
            d = r["day"] if period == "day" else r["day"].replace("-", "").replace(" ", "").replace(":", "")
            rows.append([d, r["open"], r["close"], r["high"], r["low"], r["volume"]])  # 对齐腾讯 klines 字段序
    except (ValueError, KeyError, TypeError):
        raise HTTPException(502, "新浪K线兜底源返回异常，请稍后重试")
    if period in ("week", "month"):
        rows = resample(rows, period)  # 新浪只有日K粒度：周/月K本地聚合（口径同美股）
    return rows


async def sina_hk_kline(symbol, period, cnt):
    # 新浪港股K线（末级兜底）：klc2_kl.js 是 K2 加密格式，用 hk_decode.js（node，解密逻辑取自
    # akshare 同款实现）解出全历史日K。不复权，除净日附近与腾讯/东财前复权口径有差异
    txt = await get_text(SINA_HK_KLINE.format(symbol[2:]))
    try:
        out = await asyncio.to_thread(
            subprocess.run, ["node", str(Path(__file__).resolve().parent / "hk_decode.js")],
            input=txt.encode("utf-8"), capture_output=True, timeout=20,
            **_NO_WINDOW)  # 同 _curl_json，不闪黑框
        arr = json.loads(out.stdout.decode("utf-8"))
        rows = [[r["date"][:10], r["open"], r["close"], r["high"], r["low"], r["volume"]] for r in arr]
    except (ValueError, KeyError, TypeError, subprocess.SubprocessError):
        raise HTTPException(502, "新浪港股K线兜底源解析失败，请稍后重试")
    if period in ("week", "month"):
        rows = resample(rows, period)
    return rows


def _hk_bar_ts(d, hm):
    # 分钟K时间戳 = 桶内最后一分钟（如 09:30~09:35 的 5 分钟桶 → 0935），与东财/腾讯分钟K的结束时刻口径一致
    return d + hm


_HK_WROTE = {}  # sym -> 上次写库时间：30 秒内重复请求（同 TTL）只读不写，避免十几张卡片同时刷新把归档库写锁撞满


def _hkmin_sync(sym, pts, days):
    # 把上游最近 5 个交易日的 1 分钟点 upsert 进归档库，再取回最近 days 个交易日的全量点（含历史累积）。
    # pts 元素 = (date, hm, price, vol, prevclose)；库不可写（只读盘/被占）时抛异常，由调用方退回只用上游
    con = sqlite3.connect(HK_MIN_DB, timeout=15)
    try:
        con.execute("PRAGMA journal_mode=WAL")  # 读写共存：看盘页多卡片轮询时不能因写锁把读侧也堵住
        # 建表不受写入节流影响（幂等 DDL）：库被删重建时仍能立刻恢复
        con.execute("CREATE TABLE IF NOT EXISTS hkmin (sym TEXT NOT NULL, date TEXT NOT NULL, "
                    "hm TEXT NOT NULL, price REAL NOT NULL, vol REAL NOT NULL DEFAULT 0, "
                    "prevclose REAL NOT NULL DEFAULT 0, PRIMARY KEY (sym, date, hm))")
        now = time.time()
        if now - _HK_WROTE.get(sym, 0) > TTL:
            with con:
                con.executemany("INSERT OR REPLACE INTO hkmin (sym, date, hm, price, vol, prevclose) "
                                "VALUES (?, ?, ?, ?, ?, ?)", [(sym,) + tuple(p) for p in pts])
            _HK_WROTE[sym] = now
        dates = [r[0] for r in con.execute(
            "SELECT DISTINCT date FROM hkmin WHERE sym=? ORDER BY date DESC LIMIT ?", (sym, HK_MIN_KEEP))]
        if not dates:
            return []
        keep = dates[-1]  # 保留窗口里最老的一天：只按它截断，宁可多读也不删仍要用到的历史
        rows = con.execute("SELECT date, hm, price, vol, prevclose FROM hkmin "
                           "WHERE sym=? AND date>=? ORDER BY date, hm", (sym, keep)).fetchall()
        with con:
            con.execute("DELETE FROM hkmin WHERE sym=? AND date<?", (sym, keep))
    finally:
        con.close()
    win = set(dates[:days]) if days else set(dates)  # 本次只聚合要的天数，更老的继续留在库里
    return [tuple(r) for r in rows if r[0] in win]


def _hkmin_agg(d, pts, step):
    # 单日 1 分钟点 → 分钟K：桶不跳午休；开=上一分钟价（当日首桶用昨收），高/低覆盖开收与桶内极值，量=桶内合计
    out, prev = [], (pts[0][3] or pts[0][1])
    for seg in ([p for p in pts if p[0] <= "1200"], [p for p in pts if p[0] > "1200"]):
        n = len(seg)
        if not n:
            continue
        # 分桶以「间隔」计：首点是开盘快照，之后每分钟一个间隔。首桶 = step 个间隔（step+1 个点），
        # 余数落在段尾的短桶（如上午 09:30~12:00 × 60 分 = [61,60,30] 点 → 10:30/11:30/12:00）
        m = n - 1
        k, rem = (m // step, m % step) if m >= step else (0, 0)
        sizes = ([step + 1] + [step] * (k - 1) + ([rem] if rem else [])) if k else [n]
        i = 0
        for size in sizes:
            chunk, i = seg[i:i + size], i + size
            o = prev
            hi, lo = max(o, chunk[0][1]), min(o, chunk[0][1])
            v = 0.0
            for _, price, vol, _pc in chunk:
                hi, lo, v = max(hi, price), min(lo, price), v + vol
            out.append([_hk_bar_ts(d, chunk[-1][0]), o, chunk[-1][1], hi, lo, v])
            prev = chunk[-1][1]  # 下一桶的开盘价 = 本桶末价
    return out


async def _sina_hk_points(symbol):
    # 新浪港股分时：带 prevclose（当日首桶开盘价最准），但当日盘中/刚收盘时可能停在最后一笔分时上
    # 该域有个别 IP 会卡到 15s 才报超时（换个连接就快）：限 6s 重试，别让首次取数卡十几秒
    url, now, txt = SINA_HK_MIN.format(symbol[2:]), time.time(), None
    hit = _CACHE.get(url)
    if hit and now - hit[0] < TTL:
        txt = hit[1]
    for _ in range(3 if txt is None else 0):
        try:
            async with httpx.AsyncClient(timeout=6, headers=UA, trust_env=False) as cli:
                txt = (await cli.get(url)).content.decode("utf-8", errors="replace")
            if len(_CACHE) > 300:
                _CACHE.clear()
            _CACHE[url] = (now, txt)
            break
        except Exception:  # 连接超时/断流：交给腾讯多日分时补点
            txt = None
    pts = []
    if not txt:
        return pts
    try:
        days = (json.loads(txt).get("result") or {}).get("data") or []
    except (ValueError, TypeError):
        return pts
    for day in days:
        if not day:
            continue
        d = str(day[0].get("date", "")).replace("-", "")  # "2026-10-26" → "20261026"
        pc = float(day[0].get("prevclose") or day[0]["price"])  # 当日首根的开盘参考价
        for p in day:
            pts.append((d, p["m"][:5].replace(":", ""), float(p["price"]),
                        float(p["volume"] or 0), pc))  # "09:30:00" → "0930"
    return pts


async def _tencent_hk_points(symbol):
    # 腾讯港股多日分时：无 prevclose（用当日首点价代开盘价），但当日收盘后能补到 16:00 最后一分钟
    try:
        d0 = (await get_json(TENCENT_HK_DAY.format(symbol[2:]))).get("data") or {}
    except HTTPException:
        return []
    pts = []
    for day in (((d0.get(symbol) or {}).get("data") or []) if isinstance(d0, dict) else []):
        raw = (day or {}).get("data") or []
        if not raw:
            continue
        d = str(day.get("date") or "")
        f0 = raw[0].split()  # 点格式 "0930 0.062 0 0.000"：时间 价 量 成交额
        pc = float(f0[1]) if len(f0) > 1 else 0.0
        for s in raw:
            f = s.split()
            if len(f) >= 3:
                pts.append((d, f[0], float(f[1]), float(f[2]), pc))
    return pts


async def _hk_min_points(symbol):
    # 上游 1 分钟点 = 新浪分时 ∪ 腾讯多日分时。两家都只给最近 5 个交易日（无法绕过，要更长历史
    # 只能靠 hkmin.db 逐日累积），但互补：新浪带 prevclose 口径正、腾讯收盘后能补到最后 16:00 那根
    pts = await _sina_hk_points(symbol)
    tx = await _tencent_hk_points(symbol)
    if not pts:
        return tx
    if not tx:
        return pts
    seen, pc = {(p[0], p[1]) for p in pts}, {}
    for d, _hm, _price, _vol, p0 in pts:
        pc.setdefault(d, p0)
    for d, hm, price, vol, p0 in tx:
        if (d, hm) in seen:
            continue
        pc.setdefault(d, p0)
        pts.append((d, hm, price, vol, pc[d]))
    return pts


async def sina_hk_min_kline(symbol, period, need=0):
    # 港股分钟K：上游只给最近 5 个交易日 1 分钟点（新浪与腾讯同口径，东财本机不可达），故
    # ①上游点写进本地归档库 hkmin.db ②再按 need 反推要几天，从库里取出来聚合成 m5/m15/m30/m60。
    # 这样程序每多跑一天，港股分钟K 就多一天历史，根数逐步追平 A 股（首次运行只有 5 天，属上游上限）
    pts = await _hk_min_points(symbol)
    if not pts:
        raise HTTPException(502, "港股分钟K上游无数据（新浪分时与腾讯多日分时均无返回），请稍后重试")
    step = int(period[1:])
    days = min(HK_MIN_KEEP, math.ceil(need / HK_BARS_PER_DAY[period]) + 2) if need else HK_MIN_KEEP
    try:
        arch = await asyncio.to_thread(_hkmin_sync, symbol[2:], pts, days)
    except Exception:  # 归档不可用（只读盘/库被占）不影响出图：退回只用本次上游数据
        arch = []
    if not arch:
        arch = sorted(pts)
    by = {}
    for d, hm, price, vol, pc in arch:
        by.setdefault(d, []).append((hm, price, vol, pc))
    rows = []
    for d in sorted(by):
        rows.extend(_hkmin_agg(d, by[d], step))
    if not rows:
        raise HTTPException(502, "港股分钟K上游无数据，请稍后重试")
    rows.sort(key=lambda r: r[0])
    return rows


_US_ROWS = {}   # usXXX -> (ts, 新浪全历史日K行)：避免每次请求重复解析几百KB
_US_SECID = {}  # usXXX -> 东财 secid（105/106/107.XXX）：跨请求记忆市场号


async def us_daily_rows(symbol):
    now = time.time()
    hit = _US_ROWS.get(symbol)
    if hit and now - hit[0] < TTL:
        return list(hit[1])  # 浅拷贝：调用方会补当日K线，不能污染缓存
    url = f"{SINA_US_DAILY}?symbol={symbol[2:]}&___qn=3"
    # 一次拿全历史约 400KB，冷缓存实测可到 9s+（默认 15s 超时会被掐成 500），且上游偶发限流软失败，
    # 统一重试一次再判定，别把「等一下就好」的抖动甩成 500 / 502
    arr = None
    for _ in range(2):
        try:
            txt = await get_text(url, timeout=US_DAILY_TIMEOUT)
            arr = json.loads(txt[txt.index("=(") + 2: txt.rindex("]") + 1])
        except (httpx.HTTPError, ValueError, KeyError, TypeError):
            arr = None
        if arr:
            break
        _CACHE.pop(url, None)  # get_text 会把这次的失败文本缓存 30 秒，重试必须真的回源
    if not arr:
        # 上游对「查不到的代码」也回 var _t=(null)：这属于代码无效，不是行情源故障，别让用户去等
        raise HTTPException(422, "该代码无美股日K数据（代码有误或标的已退市），请核对代码后重试")
    rows = [[r["d"], r["o"], r["c"], r["h"], r["l"], r["v"]] for r in arr]  # 统一为 [日期,开,收,高,低,量]
    if len(_US_ROWS) > 100:
        _US_ROWS.clear()
    _US_ROWS[symbol] = (now, rows)
    return list(rows)


async def us_live_bar(symbol):
    # 新浪日K要等美股收盘后才更新当日线，用腾讯实时报价补一根活动K线
    try:
        txt = await get_text(f"{QT}{symbol}", gbk=True)
    except Exception:
        return None
    if '"' not in txt:
        return None
    f = txt.split('"')[1].split("~")
    if len(f) < 35 or not f[3] or not f[30]:  # 无报价或字段不全
        return None
    price = f[3]
    op = f[5] if f[5] not in ("", "0") else price
    hi = f[33] if f[33] not in ("", "0") else str(max(float(op), float(price)))
    lo = f[34] if f[34] not in ("", "0") else str(min(float(op), float(price)))
    return [f[30][:10], op, price, hi, lo, f[6]]  # [日期,开,现价,高,低,量]


# ---------- 合股/分股事件检测（美股）：新浪日K是不复权全历史，合股日价格跳整数倍、数量反向变 ----------
# 杠杆ETF（如 SOXS）跌到个位数就反向拆分：股价×10、股数÷10、总市值不变。事件 = (生效日, 数量倍数)
_SPLIT_CACHE = {}  # usXXX -> (ts, [(生效日, 数量倍数)])：事件不常变，缓存 10 分钟
_SPLIT_RATIOS = (20.0, 10.0, 5.0, 4.0, 3.0, 2.0, 0.5, 0.25, 0.2, 0.1, 0.05)


def _guess_split_ratio(jump):
    # 跳变比值 = 比例 × (1 + 当日真实涨跌)。合股/分股比例必为整数或简单倒数，真实涨跌容差
    # -15%~+20%；多候选时取对数距离最近者（如 4.75 可能是 1:5 也可能是 1:4）
    best = None
    for r in _SPLIT_RATIOS:
        x = jump / r
        if 0.85 <= x <= 1.20:
            dist = abs(math.log(x))
            if best is None or dist < best[0]:
                best = (dist, r)
    return best[1] if best else None


async def us_split_events(symbol):
    # 从不复权日K找合股/分股生效日：价格整数倍跳变 + 成交量基准同比例反向位移双重验证。
    # 量能是关键判据——真实单日暴涨暴跌（3倍杠杆ETF可±50%）当日放量、后5日均量回落原基准；
    # 合股后股本变小，量基准永久缩到 1/比例，两者不会混淆
    now = time.time()
    hit = _SPLIT_CACHE.get(symbol)
    if hit and now - hit[0] < 600:
        return hit[1]
    rows = await us_daily_rows(symbol)
    events = []
    for i in range(1, len(rows)):
        prev_c, cur_c = float(rows[i - 1][2]), float(rows[i][2])
        if prev_c <= 0:
            continue
        jump = cur_c / prev_c
        if not (jump > 1.8 or jump < 0.55):
            continue
        r = _guess_split_ratio(jump)
        if not r:
            continue
        v0 = float(rows[i - 1][5])
        vday = float(rows[i][5]) / v0 if v0 > 0 else 1.0
        vpre = [float(x[5]) for x in rows[max(0, i - 5):i]]
        vpost = [float(x[5]) for x in rows[i + 1:i + 6]]
        vpost_r = (sum(vpost) / len(vpost)) / (sum(vpre) / len(vpre)) \
            if vpre and vpost and sum(vpre) > 0 else None
        if r >= 2:   # 合股：当日量缩且量基准下移（后5日不足时退化用当日量比，新合股当天即可判）
            ok = vday < 0.6 and (vpost_r is None or vpost_r < 0.7)
        else:        # 分股：量基准永久上移（单日放量脉冲不算，须后5日持续确认）
            ok = vpost_r is not None and vpost_r > 1.4
        if ok:
            events.append((rows[i][0], 1.0 / r))
    if len(_SPLIT_CACHE) > 100:
        _SPLIT_CACHE.clear()
    _SPLIT_CACHE[symbol] = (now, events)
    return events


async def _splits_for(con, scope):
    # 流水表里出现过的美股标的逐个取合股/分股事件（缓存复用；A股K线源本身已前复权、港股暂未
    # 接入事件检测，天然空表）。上游失败降级为空：按无事件重演，不阻断持仓/订单主链路
    syms = [r["symbol"] for r in con.execute(
        f"SELECT DISTINCT symbol FROM {_tbl(scope, 'orders')} WHERE symbol LIKE 'us%'").fetchall()]
    if not syms:
        return {}
    results = await asyncio.gather(*(us_split_events(s) for s in syms), return_exceptions=True)
    return {s: evs for s, evs in zip(syms, results)
            if isinstance(evs, list) and evs}


def resample(rows, period):
    # 美股周/月K由日K本地聚合：开=区间首日开，收=区间末日收，高=最高，低=最低，量=求和
    out = {}
    for r in rows:
        if period == "month":
            key = r[0][:7]
        else:
            y, w, _ = datetime.date.fromisoformat(r[0]).isocalendar()
            key = f"{y}-{w:02d}"
        b = out.get(key)
        if b is None:
            out[key] = list(r)
        else:
            b[2], b[5] = r[2], str(float(b[5]) + float(r[5]))
            if float(r[3]) > float(b[3]):
                b[3] = r[3]
            if float(r[4]) < float(b[4]):
                b[4] = r[4]
    return list(out.values())


async def us_kline(symbol, period, limit, start, end):
    rows = await us_daily_rows(symbol)
    live = await us_live_bar(symbol)
    if live:
        if rows and live[0] == rows[-1][0]:
            rows[-1] = live  # 收盘后新浪已带当日线，用报价刷新最后一根
        elif not rows or live[0] > rows[-1][0]:
            rows.append(live)
    if period in ("week", "month"):
        rows = resample(rows, period)
    ind = indicators([float(r[2]) for r in rows])  # 新浪源给全历史：指标先在全体上算（天然含预热段）
    if start or end:
        s, e = start.replace("-", ""), end.replace("-", "")
        idx = [i for i, r in enumerate(rows) if (not s or r[0].replace("-", "")[:8] >= s) and (not e or r[0].replace("-", "")[:8] <= e)]
        je = [i for i, r in enumerate(rows) if e and r[0].replace("-", "")[:8] <= e]
        tail = rows[max(0, je[-1] - 1):je[-1] + 1] if je else []  # 截止日收盘：不晚于 end 的最后两根，不受 start 约束（区间皆为非交易日时前端仍能取到"当日价"）
        if idx:
            rows, ind = rows[idx[0]:idx[-1] + 1], _ind_slice(ind, idx[0], idx[-1] + 1)
        else:
            rows, ind = [], {}
    else:
        n = len(rows)
        rows = rows[-limit:]
        ind = _ind_slice(ind, n - len(rows), n)
        tail = []
    if period == "day" and len(tail) >= 2:
        # 截止日恰为合股/分股生效日：tail 前一根是不复权旧价，换算到截止日股本基准——卡片涨跌
        # 幅按当天真实涨跌而非跳空虚大（K线图仍画真实历史价，跳空缺口客观存在；周/月K聚合键
        # 无日粒度，不做此修正）。只改收盘一列，前端仅用它做涨跌基准
        try:
            evs = await us_split_events(symbol)
        except Exception:
            evs = []
        for d, m in evs:
            if d == tail[-1][0]:
                tail = [list(tail[0]), list(tail[1])]
                tail[0][2] = str(float(tail[0][2]) / m)
                break
    return {"symbol": symbol, "period": period, "klines": rows, "ind": ind, "tail": tail}


async def us_min_rows(symbol, period, src=""):
    # src="em"（只有反手页会传）：新浪对 usDULL 这类冷门反向 ETN 只给有成交的时段，东财逐桶出全；
    # 东财拿不到就回退新浪，保证页面上始终有图。但必须把「实际用的是哪个源 + 为什么没切过去」一并回传：
    # 早先这里静默降级，前端切了数据源拿到的还是新浪的同一份数据，看起来就是「切换数据源毫无变化」
    # 返回三元组 (rows, 实际源, 降级原因)
    if src == "em":
        try:
            return (await em_us_min_rows(symbol, period)), "em", ""
        except HTTPException as e:
            # 降级取新浪（不带 src，不会再试一次东财）；递归回来同样是三元组，只留 rows
            rows, _, _ = await us_min_rows(symbol, period)
            return rows, "sina", str(e.detail)
    # 新浪美股分钟K：一次只给最近约 1023 根（m5 约两周、m15 约两月、m30 约一季、m60 约半年），
    # 不支持翻页。时间戳（美东 09:30~16:00）转成腾讯口径的 12 位紧凑串 YYYYMMDDHHMM，
    # 与 A股/港股分钟K 在 /api/kline 输出里完全一致，前端无需分流处理
    url = f"{SINA_US_MINK}?symbol={symbol[2:]}&type={US_MIN_TYPE[period]}"
    arr = None
    for _ in range(2):  # 新浪偶发连接超时（实测 m30 会超时一次）且会回 null：重试一次再报，不给前端抛 500
        try:
            txt = await get_text(url)
            arr = json.loads(txt[txt.index("=(") + 2: txt.rindex("]") + 1])
        except (httpx.HTTPError, ValueError, KeyError, TypeError):
            arr = None
        if arr:
            break
        _CACHE.pop(url, None)  # 失败文本会被 get_text 缓存 30 秒，重试必须真的回源
    if not arr:
        raise HTTPException(502, "美股分钟K源无返回（连接超时或该代码无数据），请稍后重试")
    try:
        # 上游时间为 "2026-10-30 15:35:00"：先截到分钟再紧凑化，得 12 位 YYYYMMDDHHMM（丢掉秒）
        rows = [[r["d"][:16].replace("-", "").replace(" ", "").replace(":", ""),
                r["o"], r["c"], r["h"], r["l"], r["v"]] for r in arr]  # 统一为 [时间,开,收,高,低,量]
    except (KeyError, TypeError, AttributeError):
        raise HTTPException(502, "美股分钟K源返回异常，请稍后重试")
    if not rows:
        raise HTTPException(422, "该代码无美股分钟K数据（代码有误或标的已退市），请核对代码后重试")
    return rows, "sina", ""


async def us_min_kline(symbol, period, limit, start, end, src=""):
    # 美股分钟K（不复权）：指标同样先在全体取数上算（天然含预热段），再按窗口/区间切片对齐
    raw, used, src_err = await us_min_rows(symbol, period, src)
    ind = indicators([float(r[2]) for r in raw])
    if start or end:
        s, e = start.replace("-", ""), end.replace("-", "")
        idx = [i for i, r in enumerate(raw) if (not s or r[0][:8] >= s) and (not e or r[0][:8] <= e)]
        if idx:
            rows, ind = raw[idx[0]:idx[-1] + 1], _ind_slice(ind, idx[0], idx[-1] + 1)
        else:
            rows, ind = [], {}
    else:
        n = len(raw)
        rows = raw[-limit:]
        ind = _ind_slice(ind, n - len(rows), n)
    # src/src_err：这份 K 线实际走的源（sina/em）与降级原因，前端据此提示「切了东财但回落到新浪」
    return {"symbol": symbol, "period": period, "klines": rows, "ind": ind, "tail": [],
            "src": used, "src_err": src_err}


async def _em_trends(secid):
    url = (f"{EM_TRENDS}?secid={secid}&ndays=1&iscr=0&fields1=f1,f2,f3,f4,f5,f6,f7,f8"
           "&fields2=f51,f52,f53,f54,f55,f56,f57,f58")
    try:
        d = await asyncio.to_thread(_curl_json, url)  # 东财掐 Python 客户端连接，走系统 curl（见 _curl_json 注释）
    except Exception:
        return None
    return d.get("data") or {}


async def us_minute(symbol):
    code = symbol[2:]
    secid = _US_SECID.get(symbol)
    data = await _em_trends(secid) if secid else None
    if not (data or {}).get("trends"):
        for mk in ("105", "106", "107"):  # 市场号未知（纳指/纽交所/美交所），逐一探测
            dd = await _em_trends(f"{mk}.{code}")
            if (dd or {}).get("trends"):
                _US_SECID[symbol] = f"{mk}.{code}"
                data = dd
                break
    tr = (data or {}).get("trends") or []
    if not tr:
        return {"error": "美股分时暂不可用（上游东财限流），可先看日K"}
    pts, cv, ca = [], 0.0, 0.0
    for line in tr:
        a = line.split(",")  # 时间,开,收,高,低,量,额,均价
        cv += float(a[5])
        ca += float(a[6])
        pts.append(f"{a[0][11:13]}{a[0][14:16]} {a[2]} {cv:.0f} {ca:.3f}")  # 与腾讯分时点格式对齐
    return {"symbol": symbol, "quote": ["200", "", code, tr[-1].split(",")[2], str(data.get("prePrice") or "")],
            "date": tr[0][:10], "points": pts}


MA_WARM = 124  # 均线预热根数：MA125 需 125 根，多取 124 根更早历史做预热，窗口/区间首根即出 MA85/MA125


def _ind_slice(ind, i0, i1):
    # ind 各数组与取数序列等长：按 [i0, i1) 切片，保证指标与返回的 klines 逐根对齐
    return {k: v[i0:i1] for k, v in ind.items()}


def ema(vals, p):
    k = 2 / (p + 1)
    out, e = [], vals[0]
    for v in vals:
        e = v * k + e * (1 - k)
        out.append(e)
    return out


def indicators(closes):
    # 均线 MA3/5/10/85/125 + MACD(5,10,3)，与看盘软件口径一致（EMA 从首根种子起步）
    # MA20 是反手页的出场辅线（收盘跌破 MA20 或 MA85 任一即全平），MA10 保留下发供其它页面展示
    if not closes:
        return {}
    n = len(closes)

    def ma(p):
        return [round(sum(closes[i - p + 1 : i + 1]) / p, 4) if i >= p - 1 else None for i in range(n)]

    e5, e10 = ema(closes, 5), ema(closes, 10)
    dif = [a - b for a, b in zip(e5, e10)]
    dea = ema(dif, 3)
    return {
        "ma3": ma(3), "ma5": ma(5), "ma10": ma(10), "ma20": ma(20), "ma85": ma(85), "ma125": ma(125),
        "dif": [round(x, 4) for x in dif],
        "dea": [round(x, 4) for x in dea],
        "macd": [round(2 * (d - e), 4) for d, e in zip(dif, dea)],
    }


WEB_DIR = Path(__file__).resolve().parent.parent / "web"
# 前端库本地化目录（jsdelivr 曾被网络阻断致页面空白，React/ECharts 等 4 个库改由本机托管）
app.mount("/vendor", StaticFiles(directory=WEB_DIR / "vendor"))


@app.get("/")
async def index():
    return FileResponse(WEB_DIR / "index.html", headers={"Cache-Control": "no-store"})


@app.get("/fanshou.html")
async def fanshou_page():
    # 反手页：上下双标的分钟K + 跨标的止损反手回测（strategy.html 已废弃删除）
    return FileResponse(WEB_DIR / "fanshou.html", headers={"Cache-Control": "no-store"})


@app.get("/api/health")
async def health():
    return {"ok": True, "source": "tencent-free"}


@app.get("/api/kline")
async def kline(symbol: str = Query(...), period: str = "day", limit: int = 300,
                start: str = "", end: str = "", src: str = ""):
    hk_days = None  # 仅港股分钟K 赋值：实际覆盖的交易日数（日K/美股分支保持 None）
    if symbol.startswith("us"):
        if period in DAY_PERIODS:
            return await us_kline(symbol, period, limit, start, end)
        if period in MIN_PERIODS:  # 分钟K默认走新浪 getMinK（腾讯 mkline 不收 us 代码）；src=em 时可切东财（仅反手页）
            return await us_min_kline(symbol, period, limit, start, end, src)
        return {"error": f"period 只支持: {sorted(DAY_PERIODS | MIN_PERIODS)}"}
    if period in DAY_PERIODS:
        cnt = 800 if (start or end) else limit + MA_WARM  # 筛选态多取防目标区间落在窗口外；平时多取供均线预热
        try:
            d = (await get_json(f"{BARE}/fqkline/get?param={symbol},{period},,,{cnt},qfq"))["data"][symbol]
            # 前复权键：A股为 qfqday/qfqweek/qfqmonth，港美股无复权用 day/week/month
            key = ("qfq" + period) if ("qfq" + period) in d else period
            raw = d[key]
        except HTTPException:  # 腾讯 ifzq/proxy 全线被 WAF 挑战：逐级降级 东财(curl) → 新浪（A股/港股）
            try:
                raw = await em_kline(symbol, period, cnt)
            except HTTPException:
                if symbol.startswith("hk"):
                    raw = await sina_hk_kline(symbol, period, cnt)
                elif symbol[:2] in ("sh", "sz"):
                    raw = await sina_kline(symbol, period, cnt)
                else:
                    raise
    elif period in MIN_PERIODS:
        raw = None
        if not symbol.startswith("hk"):  # 港股分钟K：腾讯 mkline 返回 param error、东财港股分钟K恒为空，直走新浪聚合，不白撞两轮
            try:
                d0 = (await get_json(f"{BARE}/kline/mkline?param={symbol},{period},,{limit + MA_WARM}")).get("data")  # 分钟K同样多取预热
                d = (d0.get(symbol) or {}) if isinstance(d0, dict) else {}
                raw = d.get(period)
            except HTTPException:
                pass
        if not raw:  # 腾讯分钟K拿不到（被 WAF 拦或该标的本就不支持）：逐级降级 东财(curl) → 新浪（A股）/ 新浪分时聚合（港股）
            if symbol.startswith("hk"):
                raw = await sina_hk_min_kline(symbol, period, limit + MA_WARM)  # 本地归档累积 + 聚合出 m5/m15/m30/m60
                hk_days = len({r[0][:8] for r in raw})  # 实际覆盖交易日数，前端据此提示「根数为何比 A 股少」
            else:
                try:
                    raw = await em_kline(symbol, period, limit + MA_WARM)
                except HTTPException:
                    raw = None
                if not raw and symbol[:2] in ("sh", "sz"):
                    raw = await sina_kline(symbol, period, limit + MA_WARM)
        if not raw:
            return {"error": "该标的暂不支持分钟K（上游各源均无数据）"}
    else:
        return {"error": f"period 只支持: {sorted(DAY_PERIODS | MIN_PERIODS)}"}
    ind = indicators([float(r[2]) for r in raw])  # 指标在全量取数上算（含预热段），再切片对齐返回窗口
    if start or end:
        s, e = start.replace("-", ""), end.replace("-", "")
        idx = [i for i, r in enumerate(raw) if (not s or r[0].replace("-", "")[:8] >= s) and (not e or r[0].replace("-", "")[:8] <= e)]
        rows = raw[idx[0]:idx[-1] + 1] if idx else []
        ind = _ind_slice(ind, idx[0], idx[-1] + 1) if idx else {}
        je = [i for i, r in enumerate(raw) if e and r[0].replace("-", "")[:8] <= e]
        tail = raw[max(0, je[-1] - 1):je[-1] + 1] if je else []  # 截止日收盘：不晚于 end 的最后两根，不受 start 约束（区间皆为非交易日时前端仍能取到"当日价"）
    else:
        n = len(raw)
        rows = raw[-limit:]
        ind = _ind_slice(ind, n - len(rows), n)
        tail = []
    return {
        "symbol": symbol,
        "period": period,
        "klines": rows,
        "ind": ind,
        "tail": tail,
        "hk_min_days": hk_days,  # 仅港股分钟K 有值：上游只给 5 个交易日，本地归档累积后会逐日变大
    }


# ---------- 回测：单票 + 3 根均线 + K线实体箱体（策略类型见 BT_STRATS）----------
# 口径：docs/回测规则口径.md。与 orders/orders_live 完全隔离，只在内存里重演，不落库。
# 买卖只看均线：MA3 上穿 MA5 当根起每根都买，MA3 下穿 MA5（死叉）当根全部清仓；箱体条件不再参与买入，
# 只用于卖出后重新入场的确认：今日实体底高于前一根实体底 + 前一根实体高度的 2/3 才算箱体重新向好
BT_RESUME = 2.0 / 3.0
# 买入硬过滤①：MA3 最多侵入实体底部 20% 高度（实体至少 80% 站在 MA3 上方），且 MA3 必须在实体顶之下
BT_PENET = 0.2
# A 股专用硬止损：当日收盘较前一根收盘跌 4% 及以上（含 4%）→ 全部清仓
BT_DROP = 0.04
# 半份买入（v2.6，2026-10-29）：正常买入被「实体 80% 站上 MA3」挡住、但实体落进 MA3 的部分在 20%~45% 之间的
# 中段回踩——只要这根是红 K、实体顶高于前一根实体顶、MA3 上行且幅度 ≥ 0.1%，就买半份（每次买入额的一半），图上黄色 B
BT_HBODY = 0.45
# 「MA3 趋势向上」的最小斜率：当根 MA3 相对前一根至少涨 0.5%，才算向上（只看高低不算趋势）
BT_UP = 0.005
# 策略类型：两套共用同一份 bt_run 规则，只有取数周期不同
#   day=日k占Ma3（默认，每根=1 个交易日）  m60=1小时k占Ma3（每根=1 小时，A股每天 4 根）
# m60 的根数上限：腾讯分钟K 单次最多约 800 根（超过 800 上游回落到 320 根），故 limit+MA_WARM 卡在 800
BT_STRATS = {"day": {"period": "day", "label": "日k占Ma3", "limit": 800},
             "m60": {"period": "m60", "label": "1小时k占Ma3", "limit": 800 - MA_WARM},
             # 止损反手（Stop-and-Reverse）：5 分钟 K 上按箱体破位反手。上游 m5 单次最多给 480 根，
             # 过量请求会回落到 320 根，故 limit 卡在 660（+MA_WARM=784，实测可稳定返回 660 根 ≈ 14 个交易日）
             "sr5": {"period": "m5", "label": "5分钟k止损反手", "limit": 660}}
# 止损反手可选的 K 线周期 → 取数根数：m5 上游单次上限最低（超 480 会回落 320），故卡 660；其余周期沿用 676（+预热=800）
# m1 同样卡 676（cnt=800 实测稳定返回 800 根）：搭配前端默认近 2 个交易日，A股约 480 根 / 美股约 782 根 / 港股约 664 根
SR_LIMITS = {"m1": 676, "m5": 660, "m15": 676, "m30": 676, "m60": 676,
             # 日K：单一标的日线历史足够长，400 根（+预热 124 = 524）足以盖住前端默认的最近 1 个月（约 22 个交易日）区间
             "day": 400}
# ---------- 止损反手 v7（2026-11-02：站上当根买、掉下当根卖，两边各看自己的 MA5/MA85）----------
# 用户口径：快线（MA5）站上慢线（MA85）就买，掉下就卖——两条腿各自适用，不当根不延迟。
# 实测旧 v3「前一根实体一破就反手」= 拿 1 根 K 的噪声当信号，10 个交易日换手 195 次、胜率 30.8%、-20.49%。
# v4 箱体突破、v5 只看 A 的均线、v6 加 0.5% 缓冲 + 连续 2 根确认均已作废：用户要求规则能逐根对上图。
# 买卖都是当根收盘价成交，不做缓冲/确认/冷却，也不加移动止损。
# v10（2026-11-02）：卖点由「跌破 MA85」单线扩为「跌破 MA20 或 MA85」双线并存——收盘价先破哪条就当根全平；
# v12 把辅线由 MA10 改为 MA20（用户：“10 日线不行，换成 20 日线”），MA20 按当前 K 线周期取 20 根。
SR_MA_FAST = 5      # 快线（MA5）
SR_MA_SLOW = 85     # 慢线（MA85）
SR_MA_MID = 20      # 出场辅线（MA20）：与 MA85 并存，持仓侧收盘跌破任意一条即当根全平
SR_MA_BUF = 0.0     # 乖离缓冲：0 = 只看 MA5 与 MA85 的真实相对位置
# v11（2026-11-02 用户口径）：买点再加一道门槛——当根 K 柱「实体底」（开盘与收盘取低者，不含影线）
# 必须严格高于 MA85，即实体要完全长在慢线上方；只靠均线交叉、K 柱还在慢线下方的当根不买。
SR_REQ_BODY = True  # True = 买点要求实体底 > MA85；False = 回退成只看 MA5 > MA85
# v12（2026-11-02 用户口径）：① 出场辅线 MA10 换成 MA20（跌到 MA20 之下就全卖）；
# ② 买回/加仓要求价格「涨到 5 日线以上」——当根收盘价必须高于自己的 MA5。
SR_BUY_ABOVE_FAST = True  # True = 买点/加仓要求当根收盘价 > MA5；False = 不看这一条
# v13（2026-11-02 用户口径）：买点再补一条与卖点对称的门槛——当根收盘价必须在自己的 MA20 之上。
# 用户原话「上升通道一直买，下降到达 20 日线就全卖，且后续一直是下降通道就不买」：
# 原先卖点看 MA20（跌破全平）而买点完全不看 MA20，会出现「跌破 MA20 卖掉 → 下一根反弹站上 MA5、
# 却仍在 MA20 下方又买回」的来回磨损。补上门槛后，收盘在 MA20 下方时一律不买/不加仓，
# 必须等价格重新站回 MA20 之上（通道修复）才恢复逐根 1 万的加仓，卖/买对 MA20 互为镜像。
SR_BUY_ABOVE_MID = True  # True = 买点/加仓要求当根收盘价 > MA20；False = 不看这一条
# v15（2026-11-14 用户口径）：买卖各补一道「箱体（实体开→收）相对前一根的升降」门槛。
#   买：当根箱体顶和底都高于前一根 → 才算渠道抬升，与上面四条并行（AND）；
#   卖：当根箱体顶和底都低于前一根 → 立刻全平（与买点严格对称，只要破底不改顶不算）。
#   区间首根无前一根可比，抬升/跌破都不成立（不买、不触发这一条卖点）。
SR_REQ_BOX_UP = True   # True = 买点/加仓要求当根实体顶、底都 > 前一根实体顶、底
SR_SELL_BOX_DN = True  # True = 当根实体顶、底都 < 前一根实体顶、底时当根全平（卖点第三条）
# v17（2026-11-22 用户口径，仅全额档 full=True 生效）：再补一条卖点——
#   当根是阴线（收 < 开），且当根实体底已跌进上一根实体的下 1/5 区间
#   （实体底 < 上一根实体底 + 上一根实体高度 × 1/5），同时 MA3 拐头向下（当根 MA3 < 前一根）→ 当根全部卖出。
#   与另三条并列（OR）；分批档不受影响，区间首根无前一根可比故不触发。
SR_SELL_BEAR_BOX = True  # True = 全额档启用「阴线跌进上一根实体下1/5 + MA3下行」当根全平
SR_BEAR_FRAC = 0.2       # 下 1/5 区间：上一根实体高度的五分之一
SR_BEAR_MA = 3           # 这条卖点看的短均线根数（MA3）
SR_CONFIRM = 1      # 连续确认根数：1 = 当根就动手
SR_CD = 0           # 两次动作之间的冷却根数：0 = 不冷却，破位当根即可反手
SR_TRAIL = None     # 移动止损倍数：None = 不设止损（卖点只有掉下慢线）
SR_EACH = 10000.0   # 每笔买入金额上限：趋势没坏就每根再加一笔，现金不够一笔就停手
# v14（2026-11-02 用户口径）：页面新增「全额策略」按钮——判据不变，只换资金口径：
# full=True 时买入一次把可用现金全额买入、卖出仍一次性全平，不逐根 1 万加仓（由 /api/backtest 的 full 参数传入）。
SR_FULL = False     # 默认仍为每根 SR_EACH 加仓；页面点「全额策略」时以请求参数 full=true 覆盖
SR_ATR_N = 14       # ATR 周期
SR_COST = 0.0005    # 单边成本（价差+滑点），买卖各扣一次


def bt_lab(v):
    # 分钟K上游给 14 位紧凑串（202610281030），转成 "2026-10-28 10:30"：同一天有多根，
    # 坐标轴/成交明细/买卖点对位都必须到分钟，否则同日的多笔成交会被绘制到第一根上
    s = str(v)
    if len(s) >= 12 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]} {s[8:10]}:{s[10:12]}"
    return s[:16] if len(s) > 10 else s[:10]


def bt_box(r):
    # K线箱体 = 实体（开→收）的长方形，上下影线不计
    o, c = float(r[1]), float(r[2])
    return max(o, c), min(o, c), abs(c - o)


def bt_gc(ma3, ma5, i):
    # MA3 金叉 MA5：当根 MA3 由「不高于 MA5」翻到「高于 MA5」，只认上穿的那一根。
    # 金叉是买入区间的起点：当根买第一笔，之后每根继续买，直到 bt_dc 死叉清仓。
    if i <= 0 or i >= len(ma3) or i >= len(ma5):
        return False
    a, b, pa, pb = ma3[i], ma5[i], ma3[i - 1], ma5[i - 1]
    if None in (a, b, pa, pb):
        return False
    return a > b and pa <= pb


def bt_dc(ma3, ma5, i):
    # MA3 死叉 MA5：当根 MA3 由「不低于 MA5」翻到「低于 MA5」，只认下穿的那一根 → 当根收盘价清仓
    if i <= 0 or i >= len(ma3) or i >= len(ma5):
        return False
    a, b, pa, pb = ma3[i], ma5[i], ma3[i - 1], ma5[i - 1]
    if None in (a, b, pa, pb):
        return False
    return a < b and pa >= pb


def bt_run_sr(rows, capital):
    # 止损反手（Stop-and-Reverse）逐根重演：本金拆两条腿各占一半，互不共享现金，任意时刻只持一边
    #   多头腿：收盘价涨破前一根实体顶 → 用一半本金买入；收盘价跌破前一根实体底 → 卖出平掉
    #   空头腿：收盘价跌破前一根实体底 → 用一半本金开空；收盘价涨破前一根实体顶 → 买入平掉
    # 破位/突破一律以当根**收盘价**确认（盘中最高最低触及不算），按收盘价成交、不计手续费。
    # 回测按「可做空」模拟，A 股实盘没有做空通道，这里的空头腿只用于验证规则本身。
    half = float(capital) / 2
    cash_l, qty_l, cost_l = half, 0.0, 0.0  # 多头腿：现金 / 持仓数量 / 开仓价
    cash_s, qty_s, cost_s = half, 0.0, 0.0  # 空头腿：现金 / 空头数量 / 开空价
    trades, nav = [], []
    peak, mdd, win, closed, realized_all = float(capital), 0.0, 0, 0, 0.0
    n_long = n_short = 0
    for i, r in enumerate(rows):
        date = r[0][:16] if len(r[0]) > 10 else r[0][:10]  # 日K 到日，5 分钟K 到分钟
        close = float(r[2])
        if i > 0:  # 区间首根没有「前一根」，等第二根起才开始判定破位
            ptop, pbot, _ph = bt_box(rows[i - 1])
            if close > ptop:  # 涨破前一根实体顶：先平空，再开多
                if qty_s > 0:
                    gain = (cost_s - close) * qty_s
                    trades.append({"date": date, "side": "buy", "leg": "short", "reason": "sc",
                                   "price": round(close, 4), "qty": round(qty_s, 4),
                                   "amount": round(close * qty_s, 2), "realized": round(gain, 2)})
                    cash_s -= close * qty_s
                    qty_s, cost_s = 0.0, 0.0
                    closed += 1
                    realized_all += gain
                    if gain > 0:
                        win += 1
                if qty_l <= 0:
                    q = half / close
                    trades.append({"date": date, "side": "buy", "leg": "long", "reason": "lo",
                                   "price": round(close, 4), "qty": round(q, 4),
                                   "amount": round(half, 2), "realized": None})
                    cash_l -= close * q
                    qty_l, cost_l = q, close
                    n_long += 1
            elif close < pbot:  # 跌破前一根实体底：先平多，再开空
                if qty_l > 0:
                    gain = (close - cost_l) * qty_l
                    trades.append({"date": date, "side": "sell", "leg": "long", "reason": "lc",
                                   "price": round(close, 4), "qty": round(qty_l, 4),
                                   "amount": round(close * qty_l, 2), "realized": round(gain, 2)})
                    cash_l += close * qty_l
                    qty_l, cost_l = 0.0, 0.0
                    closed += 1
                    realized_all += gain
                    if gain > 0:
                        win += 1
                if qty_s <= 0:
                    q = half / close
                    trades.append({"date": date, "side": "sell", "leg": "short", "reason": "so",
                                   "price": round(close, 4), "qty": round(q, 4),
                                   "amount": round(half, 2), "realized": None})
                    cash_s += close * q
                    qty_s, cost_s = q, close
                    n_short += 1
        # 净值 = 多头腿（现金+市值）+ 空头腿（卖空所得现金 - 空头市值）
        equity = cash_l + qty_l * close + cash_s - qty_s * close
        if equity > peak:
            peak = equity
        dd = equity / peak - 1
        if dd < mdd:
            mdd = dd
        nav.append({"date": date, "equity": round(equity, 2), "pct": round((equity / capital - 1) * 100, 4)})
    end_eq = nav[-1]["equity"] if nav else float(capital)
    total = (end_eq / capital - 1) * 100
    days = 0
    if len(rows) >= 2:
        days = (datetime.date.fromisoformat(rows[-1][0][:10]) - datetime.date.fromisoformat(rows[0][0][:10])).days
    years = days / 365
    px = [float(r[2]) for r in rows]
    float_pnl = (px[-1] - cost_l) * qty_l + (cost_s - px[-1]) * qty_s
    return {
        "trades": trades, "nav": nav,
        "stats": {
            "capital": round(float(capital), 2), "end": round(end_eq, 2),
            "total": round(total, 2), "mdd": round(mdd * 100, 2),
            "ann": round((pow(1 + total / 100, 1 / years) - 1) * 100, 2) if years >= 0.25 else None,
            "buys": sum(1 for t in trades if t["side"] == "buy"),
            "sells": sum(1 for t in trades if t["side"] == "sell"),
            "longs": n_long, "shorts": n_short,  # 开多/开空次数（次数口径与 buys/sells 不同）
            "closes": closed,  # 平仓次数（lc + sc，即胜率的分母）
            "win": win, "winrate": round(win / closed * 100, 1) if closed else None,
            "realized": round(realized_all, 2),
            "pnl": round(end_eq - float(capital), 2),   # 本策略盈利金额（期末资金 - 本金）
            "open_qty": round(qty_l, 4), "open_cost": round(cost_l, 4),
            "short_qty": round(qty_s, 4), "short_cost": round(cost_s, 4),
            "float_pnl": round(float_pnl, 2),
            "first": rows[0][0][:10] if rows else "", "last": rows[-1][0][:10] if rows else "",
            "n": len(rows), "days": days,
        },
    }


def sr_atr(rows, n=SR_ATR_N):
    # ATR 与 K 线等长：首 n-1 根用已有根数算（不返回 None，避免开头几十根全被跳过）
    out, trs, pc = [], [], None
    for r in rows:
        hi, lo, c = float(r[3]), float(r[4]), float(r[2])
        tr = hi - lo if pc is None else max(hi - lo, abs(hi - pc), abs(lo - pc))
        trs.append(tr)
        win = trs[-n:]
        out.append(sum(win) / len(win))
        pc = c
    return out


def sr_ma(rows, n):
    # 简单均值；不够 n 根时返回 None（由调用方决定不交易）
    out, s = [], 0.0
    for i, r in enumerate(rows):
        s += float(r[2])
        if i >= n:
            s -= float(rows[i - n][2])
        out.append(s / n if i >= n - 1 else None)
    return out


def bt_run_pair(rows_a, rows_b, sym_a, sym_b, capital,
                ma5_a=None, ma85_a=None, ma5_b=None, ma85_b=None,
                ma20_a=None, ma20_b=None, full=False, ma3_a=None, ma3_b=None, strat=None):
    # 跨标的止损反手（规则见文件头 SR_* 常量）：两条腿各看自己的均线，当根站上就买、跌破就卖。
    #   入场（v11+v12+v13+v15）：A 的 MA5 > MA85、当根实体底 > MA85、收盘价 > MA5、收盘价 > MA20、
    #     且当根箱体（实体开→收）的顶与底都高于前一根 → target=A；B 同判；
    #     两边都成立取 MA5/MA85 更大的那边，都不成立空仓。v13 的「收盘 > MA20」与卖点的「收盘 < MA20」互为镜像：
    #     跌破 MA20 卖掉后，价格没重新站回 MA20 上方就一直不买回（下降通道不接），站回去才恢复逐根加仓。
    #     实体底 = min(开盘, 收盘)，不含影线；SR_REQ_BODY/SR_BUY_ABOVE_FAST/SR_BUY_ABOVE_MID/SR_REQ_BOX_UP 各管一条门槛。
    #   离场：持仓侧自己的均线失守——收盘价跌破 MA20 或 MA85 任意一条（v12 两条并存，先破哪条算哪条）就当根全平；
    #     v15 再加一条：当根箱体顶与底同时低于前一根（渠道下移）也当根全平，由 SR_SELL_BOX_DN 开关控制。
    # 买卖各扣 SR_COST 成本；SR_TRAIL 默认 None（不额外设止损）。
    # B 的时间轴与 A 不一定逐根对齐（停牌/上市日不同）：按时间取 B 收盘/ATR/均线，缺根沿用上一根。
    # 资金：两条腿共用一份本金（v8），每笔最多 SR_EACH，趋势没坏就每根再加一笔，卖出一次性全平。
    # full=True（v14，页面「全额策略」按钮）：一次把可用现金全额买入、卖出仍一次性全平，不做每根 1 万的逐根加仓。
    #   全额买满后 cash=0，下一根的入场门禁 cash<=0 自然停手，故不需要额外的“已持仓不加仓”分支。
    # 交易规则一律从 strategies 表读（strat=_strategy_get(档位)）：门禁开关/均线根数/每笔金额/成本/资金口径
    # 都在表里，表里没这一档时才退回模块级 SR_* 常量（行为与改造前一致）
    _req_body = _strat_on(strat, "buy_body_gt_slow", SR_REQ_BODY)
    _buy_fast = _strat_on(strat, "buy_close_gt_fast", SR_BUY_ABOVE_FAST)
    _buy_mid = _strat_on(strat, "buy_close_gt_mid", SR_BUY_ABOVE_MID)
    _req_box_up = _strat_on(strat, "buy_box_up", SR_REQ_BOX_UP)
    _sell_box_dn = _strat_on(strat, "sell_box_dn", SR_SELL_BOX_DN)
    _sell_bear = _strat_on(strat, "sell_bear_box", SR_SELL_BEAR_BOX)
    _cost = float(_strat_num(strat, "cost", SR_COST))
    _each = float(_strat_num(strat, "each", SR_EACH))
    # 份额比例也在表里：buy_pct=每次买入用掉本次可用额度的百分比（=100 即打满），
    # sell_pct=卖出触发时卖掉持仓的百分比（=100 即全平）。缺行时两者都退成 1.0，与改造前写死的行为一致
    _buy_pct = float(_strat_num(strat, "buy_pct", 100)) / 100.0
    _sell_pct = float(_strat_num(strat, "sell_pct", 100)) / 100.0
    if strat:   # 资金口径也由表决定：all_in=一次打满、each=每根 _each 元逐根加仓
        full = str(strat.get("capital_mode") or "") == "all_in"
    cash = float(capital)
    qty_a, cost_a = 0.0, 0.0    # A 腿：持仓数量 / 当前这一轮累计买入本钱（含成本）
    qty_b, cost_b = 0.0, 0.0    # B 腿：同上
    bmap, batr, bma, bbody, bbox, bprev = {}, {}, {}, {}, {}, {}
    bopen, bm3 = {}, {}
    atr_b = sr_atr(rows_b)
    ma5b = ma5_b if (ma5_b and len(ma5_b) == len(rows_b)) else sr_ma(rows_b, int(_strat_num(strat, "ma_fast", SR_MA_FAST)))
    ma85b = ma85_b if (ma85_b and len(ma85_b) == len(rows_b)) else sr_ma(rows_b, int(_strat_num(strat, "ma_slow", SR_MA_SLOW)))
    ma20b = ma20_b if (ma20_b and len(ma20_b) == len(rows_b)) else sr_ma(rows_b, int(_strat_num(strat, "ma_mid", SR_MA_MID)))
    ma3b = ma3_b if (ma3_b and len(ma3_b) == len(rows_b)) else sr_ma(rows_b, int(_strat_num(strat, "ma3", SR_BEAR_MA)))
    ptop_b = pbot_b = None                     # B 自己上一根的箱体（实体）顶/底
    pm3_b = None                               # B 自己上一根的 MA3
    for r, a, f, s, t, m3 in zip(rows_b, atr_b, ma5b, ma85b, ma20b, ma3b):
        k = r[0][:16] if len(r[0]) > 10 else r[0][:10]
        bmap[k] = float(r[2])
        batr[k] = a
        bma[k] = (f, s, t)
        bopen[k] = float(r[1])                    # B 当根开盘：v17 阴线判定要用
        bm3[k] = (m3, pm3_b)                      # B 当根 / 上一根 MA3：v17 的「MA3 拐头向下」
        pm3_b = m3
        top_b, bot_b, _ = bt_box(r)
        bbody[k] = bot_b                          # 实体底：买点要求它高于 B 自己的 MA85
        bbox[k] = top_b                           # 实体顶：v15 箱体抬升/跌破要比它
        bprev[k] = (ptop_b, pbot_b)               # B 上一根箱体：按 B 自己的相邻根取，不跟 A 的下标
        ptop_b, pbot_b = top_b, bot_b
    atr_a = sr_atr(rows_a)
    ma5 = ma5_a if (ma5_a and len(ma5_a) == len(rows_a)) else sr_ma(rows_a, int(_strat_num(strat, "ma_fast", SR_MA_FAST)))
    ma85 = ma85_a if (ma85_a and len(ma85_a) == len(rows_a)) else sr_ma(rows_a, int(_strat_num(strat, "ma_slow", SR_MA_SLOW)))
    ma20 = ma20_a if (ma20_a and len(ma20_a) == len(rows_a)) else sr_ma(rows_a, int(_strat_num(strat, "ma_mid", SR_MA_MID)))
    ma3 = ma3_a if (ma3_a and len(ma3_a) == len(rows_a)) else sr_ma(rows_a, int(_strat_num(strat, "ma3", SR_BEAR_MA)))
    trades, nav = [], []
    peak, mdd, win, closed, realized_all = float(capital), 0.0, 0, 0, 0.0
    n_a = n_b = 0
    realized_a = realized_b = 0.0
    pos, last_act, ext = None, -10 ** 9, None   # pos=A/B/None；last_act=上一次买或卖的序号；ext=持仓期最有利收盘
    su = fu = 0                            # A / B 各自站在快慢线上方的连续根数
    sold_bar = -1                          # 卖出当根不再买回（下一根再说过）
    last_b = float(rows_b[0][2]) if rows_b else None

    def _mark_after_trade():
        # 净值一律按「本根成交全部落账后」记：原先是先按成交前记一次，卖出当根会漏掉那笔单边成本，
        # 使 pnl_a+pnl_b 与 pnl=end-capital 出现 0.05%×卖出市值的缺口（m5 实测差 4.99 元）。
        e = cash + qty_a * close + qty_b * last_b
        nav[-1]["equity"] = round(e, 2)
        nav[-1]["pct"] = round((e / float(capital) - 1) * 100, 4)

    for i, r in enumerate(rows_a):
        date = r[0][:16] if len(r[0]) > 10 else r[0][:10]
        close = float(r[2])
        if date in bmap:
            last_b = bmap[date]
        if last_b is None:
            continue
        px = close if pos != "B" else last_b
        if pos == "A":
            ext = max(ext, close)
        elif pos == "B":
            ext = min(ext, last_b)
        # 净值 = 现金 + A 腿市值 + B 腿市值（两条腿共用一份现金）
        equity = cash + qty_a * close + qty_b * last_b
        if equity > peak:
            peak = equity
        mdd = min(mdd, equity / peak - 1)
        nav.append({"date": date, "equity": round(equity, 2),
                    "pct": round((equity / float(capital) - 1) * 100, 4)})
        if i >= len(ma5) or ma5[i] is None:
            continue
        # MA85 预热不足（如港股 60 分档只攒到几十根）就当作“没有这条线”：忽略与它相关的门禁，其余条件照常判
        slow = ma85[i] if i < len(ma85) else None
        fast = ma5[i]
        mid = ma20[i] if i < len(ma20) else None
        fast_b, slow_b, mid_b = bma.get(date, (None, None, None))
        body_a = min(float(r[1]), close)   # 当根实体底（开、收取低者），影线不计
        body_top_a = max(float(r[1]), close)          # 当根实体顶
        ptop_a = pbot_a = None
        if i >= 1:
            ptop_a, pbot_a, _ = bt_box(rows_a[i - 1])  # 上一根箱体（实体）顶/底
        box_up_a = ptop_a is not None and body_top_a > ptop_a and body_a > pbot_a
        box_dn_a = ptop_a is not None and body_top_a < ptop_a and body_a < pbot_a
        su = su + 1 if (slow is None or fast > slow * (1 + SR_MA_BUF)) else 0
        # 买点（v11 实体底门槛 + v12 站上 MA5 + v15 箱体抬升）：均线交叉、实体长在 MA85 上方、
        # 收盘站回 MA5 之上，且当根箱体顶与底都要比前一根高
        up_a = (su >= SR_CONFIRM and (not _req_body or slow is None or body_a > slow)
                and (not _buy_fast or close > fast)
                and (not _buy_mid or mid is None or close > mid)
                and (not _req_box_up or box_up_a))
        # v17（仅全额档）：阴线 + 实体底跌进上一根实体下 1/5 区间 + MA3 拐头向下 → 当根全平
        m3a = ma3[i] if i < len(ma3) else None
        bear_a = (_sell_bear and full and i >= 1
                  and close < float(r[1])                                    # 阴线：收盘低于开盘
                  and ptop_a is not None and pbot_a is not None
                  and body_a < pbot_a + (ptop_a - pbot_a) * SR_BEAR_FRAC     # 实体底跌破上一根实体下 1/5 位置
                  and m3a is not None and ma3[i - 1] is not None and m3a < ma3[i - 1])  # MA3 掉头
        # v13：收盘在 MA20 下方视为「下降通道未修复」，一律不买——与下方 dn 的 MA20 卖点互为镜像
        # 卖点（用户口径）：K 柱收盘跌破 MA20 或 MA85 任意一条就全卖，不等 MA5 下穿（两条并存、先破哪条算哪条）；
        # v15 起再加：当根箱体顶与底同时低于前一根（渠道下移）也当根全平；v17 再加上面那条阴线卖点（仅全额档）
        dn_a = ((slow is not None and close < slow) or (mid is not None and close < mid)
                or (_sell_box_dn and box_dn_a) or bear_a)
        up_b = dn_b = bear_b = False   # bear_b 先置假：均线预热不足的区间不该因名字未绑定而报错
        if fast_b:   # B 侧只看快线能否算得出；慢线缺失时同样按“没这条线”处理
            fu = fu + 1 if (slow_b is None or fast_b > slow_b * (1 + SR_MA_BUF)) else 0
            body_b = bbody.get(date)
            top_b2 = bbox.get(date)
            ptop_b2, pbot_b2 = bprev.get(date, (None, None))
            box_up_b = (ptop_b2 is not None and top_b2 is not None and top_b2 > ptop_b2
                        and body_b is not None and body_b > pbot_b2)
            box_dn_b = (ptop_b2 is not None and top_b2 is not None and top_b2 < ptop_b2
                        and body_b is not None and body_b < pbot_b2)
            # v17（仅全额档）：B 腿同一套阴线卖点，MA3 按 B 自己的相邻根取
            bo = bopen.get(date)
            m3_now, m3_prev = bm3.get(date, (None, None))
            bear_b = (_sell_bear and full and bo is not None and last_b < bo
                      and ptop_b2 is not None and pbot_b2 is not None and body_b is not None
                      and body_b < pbot_b2 + (ptop_b2 - pbot_b2) * SR_BEAR_FRAC
                      and m3_now is not None and m3_prev is not None and m3_now < m3_prev)
            up_b = (fu >= SR_CONFIRM and (not _req_body or slow_b is None or (body_b is not None and body_b > slow_b))
                    and (not _buy_fast or last_b > fast_b)
                    and (not _buy_mid or mid_b is None or last_b > mid_b)
                    and (not _req_box_up or box_up_b))
            dn_b = ((slow_b is not None and last_b < slow_b) or (mid_b is not None and last_b < mid_b)
                    or (_sell_box_dn and box_dn_b) or bear_b)
        # 哪边趋势好买哪边：两边都满足时比快慢线乖离，都不满足时空仓
        target = None
        if up_a and up_b:
            if slow and slow_b:
                target = "A" if fast / slow >= fast_b / slow_b else "B"
            else:   # 某一侧没有 MA85（数据不够）时退回只比快线高低，避免拿两种不同量纲相除
                target = "A" if fast >= fast_b else "B"
        elif up_a:
            target = "A"
        elif up_b:
            target = "B"
        # ---- 离场：持仓标的自己掉下慢线，或移动止损 ----
        if pos == "A":
            why = ("止损" if SR_TRAIL and close < ext - SR_TRAIL * atr_a[i] else
                   "阴线破1/5+MA3下行" if bear_a else
                   "反手" if dn_a else None)
            if why:
                q0 = qty_a
                sq = q0 * _sell_pct                  # 本次卖出份额（sell_pct=100 即全部平掉）
                amt = sq * close * (1 - _cost)
                cash += amt
                gain = amt - cost_a * (sq / q0)
                trades.append({"date": date, "sym": sym_a, "side": "sell", "leg": "A", "reason": "lc",
                               "note": why, "price": round(close, 4), "qty": round(sq, 4),
                               "amount": round(amt, 2), "realized": round(gain, 2)})
                qty_a = q0 - sq
                cost_a = cost_a * (qty_a / q0)
                if qty_a <= 1e-12:                   # 卖光了才清本钱，未卖完保留余仓成本
                    qty_a, cost_a = 0.0, 0.0
                closed += 1
                realized_all += gain
                realized_a += gain
                win += 1 if gain > 0 else 0
                pos, last_act, ext = None, i, None
                sold_bar = i
        elif pos == "B":
            mtb = batr.get(date) or atr_a[i]
            if SR_TRAIL and last_b > ext + SR_TRAIL * mtb:
                why = "止损"
            elif bear_b:
                why = "阴线破1/5+MA3下行"
            elif dn_b:
                why = "反手"
            else:
                why = None
            if why:
                q0 = qty_b
                sq = q0 * _sell_pct
                amt = sq * last_b * (1 - _cost)
                cash += amt
                gain = amt - cost_b * (sq / q0)
                trades.append({"date": date, "sym": sym_b, "side": "sell", "leg": "B", "reason": "bc",
                               "note": why, "price": round(last_b, 4), "qty": round(sq, 4),
                               "amount": round(amt, 2), "realized": round(gain, 2)})
                qty_b = q0 - sq
                cost_b = cost_b * (qty_b / q0)
                if qty_b <= 1e-12:
                    qty_b, cost_b = 0.0, 0.0
                closed += 1
                realized_all += gain
                realized_b += gain
                win += 1 if gain > 0 else 0
                pos, last_act, ext = None, i, None
                sold_bar = i
        # ---- 入场/加仓（共用现金池：每笔最多 SR_EACH；趋势没坏就下一根再加一笔，换向只在旧仓位已平掉时发生）----
        # full=True 时门槛换成「现金已用完就停」、每笔金额换成全额，其余判据一字不改
        if target is None or (cash <= 0 if full else cash < _each * _buy_pct) or i - last_act < SR_CD or i == sold_bar:
            _mark_after_trade()
            continue
        if pos is not None and pos != target:
            _mark_after_trade()
            continue
        first = pos is None          # 本轮开仓的第一笔（之后同向的都是加仓）
        note = ("全额买入" if full else "站上MA5买入") if first else "仍在MA5上方加仓"
        amt = (cash if full else min(_each, cash)) * _buy_pct
        cash -= amt
        if target == "A":
            buy_qty = amt * (1 - _cost) / close
            qty_a += buy_qty
            cost_a += amt
            trades.append({"date": date, "sym": sym_a, "side": "buy", "leg": "A", "reason": "lo",
                           "note": note, "price": round(close, 4), "qty": round(buy_qty, 4),
                           "amount": round(amt, 2), "realized": None})
            if first:
                pos, last_act, ext = "A", i, close
            n_a += 1
        else:
            buy_qty = amt * (1 - _cost) / last_b
            qty_b += buy_qty
            cost_b += amt
            trades.append({"date": date, "sym": sym_b, "side": "buy", "leg": "B", "reason": "bo",
                           "note": note, "price": round(last_b, 4), "qty": round(buy_qty, 4),
                           "amount": round(amt, 2), "realized": None})
            if first:
                pos, last_act, ext = "B", i, last_b
            n_b += 1
        _mark_after_trade()
    end_eq = nav[-1]["equity"] if nav else float(capital)
    total = (end_eq / float(capital) - 1) * 100
    days = 0
    if len(rows_a) >= 2:
        days = (datetime.date.fromisoformat(rows_a[-1][0][:10]) - datetime.date.fromisoformat(rows_a[0][0][:10])).days
    years = days / 365
    px = float(rows_a[-1][2]) if rows_a else float(capital)
    px_b = last_b if last_b is not None else px
    # 每腿盈利 = 该腿已实现盈亏 + 当前持仓浮动（市值 − 本钱）；两腿之和恒等于策略总盈利
    # （v8 两条腿共用一份现金，不再有各腿独立现金，故不能再用“该腿现金+市值−半仓本金”算）
    pnl_a = realized_a + (qty_a * px - cost_a)
    pnl_b = realized_b + (qty_b * px_b - cost_b)
    float_pnl = (qty_a * px - cost_a) + (qty_b * px_b - cost_b)
    return {
        "trades": trades, "nav": nav,
        "stats": {
            "capital": round(float(capital), 2), "end": round(end_eq, 2),
            "total": round(total, 2), "mdd": round(mdd * 100, 2),
            "ann": round((pow(1 + total / 100, 1 / years) - 1) * 100, 2) if years >= 0.25 else None,
            "buys": sum(1 for t in trades if t["side"] == "buy"),
            "sells": closed,
            "longs": n_a, "shorts": n_b,  # 跨标的模式下：A 腿买入次数 / B 腿买入次数
            "flips": n_b,  # 换手次数 = 反手买反向标的的次数（新版是空仓后再进，不会同日互换）
            "closes": closed, "win": win,
            "winrate": round(win / closed * 100, 1) if closed else None,
            "realized": round(realized_all, 2),
            "realized_a": round(realized_a, 2), "realized_b": round(realized_b, 2),
            "pnl": round(end_eq - float(capital), 2),   # 整个策略的盈利金额
            "pnl_a": round(pnl_a, 2), "pnl_b": round(pnl_b, 2),
            "ret_a": round(pnl_a / float(capital) * 100, 2) if capital else None,   # 该腿盈亏占本金的比例
            "ret_b": round(pnl_b / float(capital) * 100, 2) if capital else None,
            "float_a": round(pnl_a - realized_a, 2), "float_b": round(pnl_b - realized_b, 2),
            "open_qty": round(qty_a, 4), "open_cost": round(px if qty_a else 0.0, 4),
            "short_qty": round(qty_b, 4), "short_cost": round(px_b if qty_b else 0.0, 4),
            "float_pnl": round(float_pnl, 2),
            "pair": True, "sym_a": sym_a, "sym_b": sym_b,
            "full": 1 if full else 0,   # 资金口径标识：1=一次全额买入/全额卖出，0=每根 SR_EACH 逐根加仓
            "first": rows_a[0][0][:10] if rows_a else "", "last": rows_a[-1][0][:10] if rows_a else "",
            "n": len(rows_a), "days": days,
        },
    }


# v16（2026-11-14 用户口径）：页面第三档「半额&止损反手&风险」——资金与判据都换成另一套：
#   资金：本金对半拆给 A/B 两条腿各自独立（各 capital/2），每笔买入花掉该腿自己手上的全部现金（一次打满自己那半），
#         卖出后钱回到该腿，两腿互不调剂——即“做多和做空平分全额，每笔买卖各自手上的全额”。
#   买：当根 MA3 高于前一根 MA3（3 根均线趋势向上）且当根实体顶 max(开,收) 高于前一根实体顶 → 该腿满仓买入。
#       刻意不看 MA5/MA20/MA85：风险档要的就是短周期更敏感，破了 85 线也照样持有。
#   卖：当根实体顶 <= 前一根实体顶（第二根没再抬高）→ 该腿当根全平，不等破均线。
#   区间首根没有前一根可比，既不买也不卖；B 腿按其自身相邻根取上一根（时间轴与 A 不一定逐根对齐）。
RISK_MA = 3
# 风险档成交原因（前端 SR_NAME 必须有对应中文名，否则成交气泡退化成「成交」二字）
RISK_REASON_BUY = "rb"    # 风险档买入：MA3 上行 + 实体顶抬高
RISK_REASON_SELL = "rs"   # 风险档卖出：实体顶没再抬高


def bt_run_pair_half(rows_a, rows_b, sym_a, sym_b, capital, ma3_a=None, ma3_b=None, strat=None):
    # 半额风险档：双账户各拿一半本金、各自全额进出（见文件尾 RISK_* 注释）；输出契约与 bt_run_pair 一致
    # 买卖判据从 strategies 表读（buy_ma3_up / buy_top_up / sell_top_dn），缺行时退回“三条全开”的原口径
    _need_ma3_up = _strat_on(strat, "buy_ma3_up", True)
    _need_top_up = _strat_on(strat, "buy_top_up", True)
    _sell_top_dn = _strat_on(strat, "sell_top_dn", True)
    _cost = float(_strat_num(strat, "cost", SR_COST))
    # 份额比例从表读：买=该腿可用现金的 buy_pct%，卖=持仓的 sell_pct%（100=打满/全平）
    _buy_pct = float(_strat_num(strat, "buy_pct", 100)) / 100.0
    _sell_pct = float(_strat_num(strat, "sell_pct", 100)) / 100.0
    half = float(capital) / 2
    cash_a = cash_b = half
    qty_a, cost_a = 0.0, 0.0     # A 腿：持仓数量 / 本轮买入本钱
    qty_b, cost_b = 0.0, 0.0     # B 腿：同上
    ma3 = ma3_a if (ma3_a and len(ma3_a) == len(rows_a)) else sr_ma(rows_a, int(_strat_num(strat, "ma3", RISK_MA)))
    ma3b = ma3_b if (ma3_b and len(ma3_b) == len(rows_b)) else sr_ma(rows_b, int(_strat_num(strat, "ma3", RISK_MA)))
    # B 的时间轴与 A 不一定逐根对齐：按日期取 B 的收盘/实体顶/上一根实体顶/MA3/上一根 MA3，缺根沿用上一根
    bmap, pma3_b, ptop_b = {}, None, None
    for r, m in zip(rows_b, ma3b):
        k = r[0][:16] if len(r[0]) > 10 else r[0][:10]
        top_b, _bot_b, _hgt_b = bt_box(r)
        bmap[k] = (float(r[2]), top_b, ptop_b, m, pma3_b)
        pma3_b, ptop_b = m, top_b
    trades, nav = [], []
    peak, mdd, win, closed, realized_all = float(capital), 0.0, 0, 0, 0.0
    realized_a = realized_b = 0.0
    n_a = n_b = 0
    cur_b = None                    # 当前 A 根对应的 B 状态元组（缺根时沿用上一根，但只在该日有根时才允许成交）
    last_b = None
    prev_top_a = prev_ma3_a = None  # A 自己上一根的实体顶 / MA3

    def _mark_after_trade():
        # 净值一律在成交全部落账后回写：先记后成交会漏掉当根成本（与 bt_run_pair 同一处理）
        e = cash_a + qty_a * close + cash_b + qty_b * (last_b or 0.0)
        nav[-1]["equity"] = round(e, 2)
        nav[-1]["pct"] = round((e / float(capital) - 1) * 100, 4)

    for i, r in enumerate(rows_a):
        date = r[0][:16] if len(r[0]) > 10 else r[0][:10]
        close = float(r[2])
        has_b = date in bmap
        if has_b:
            cur_b = bmap[date]
            last_b = cur_b[0]
        equity = cash_a + qty_a * close + cash_b + qty_b * (last_b or 0.0)
        if equity > peak:
            peak = equity
        mdd = min(mdd, equity / peak - 1)
        nav.append({"date": date, "equity": round(equity, 2),
                    "pct": round((equity / float(capital) - 1) * 100, 4)})
        top_a, _bot_a, _hgt_a = bt_box(r)
        m3a = ma3[i] if i < len(ma3) else None
        if i >= 1 and m3a is not None and prev_ma3_a is not None and prev_top_a is not None:
            rise_a = top_a > prev_top_a                 # 实体顶比前一根高
            if qty_a > 0 and _sell_top_dn and not rise_a:
                q0 = qty_a
                sq = q0 * _sell_pct
                amt = sq * close * (1 - _cost)
                cash_a += amt
                gain = amt - cost_a * (sq / q0)
                trades.append({"date": date, "sym": sym_a, "side": "sell", "leg": "A",
                               "reason": RISK_REASON_SELL, "note": "实体顶未抬高",
                               "price": round(close, 4), "qty": round(sq, 4),
                               "amount": round(amt, 2), "realized": round(gain, 2)})
                qty_a = q0 - sq
                cost_a = cost_a * (qty_a / q0)
                if qty_a <= 1e-12:
                    qty_a, cost_a = 0.0, 0.0
                closed += 1
                realized_all += gain
                realized_a += gain
                win += 1 if gain > 0 else 0
                _mark_after_trade()
            elif qty_a <= 0 and (not _need_ma3_up or m3a > prev_ma3_a) and (not _need_top_up or rise_a):
                amt = cash_a * _buy_pct                 # 该腿可用现金按 buy_pct 下单（100=一次打满该腿本金）
                if amt > 0:
                    qty_a = amt * (1 - _cost) / close
                    cost_a = amt
                    cash_a -= amt
                    trades.append({"date": date, "sym": sym_a, "side": "buy", "leg": "A",
                                   "reason": RISK_REASON_BUY, "note": "MA3上行+实体顶抬高",
                                   "price": round(close, 4), "qty": round(qty_a, 4),
                                   "amount": round(amt, 2), "realized": None})
                    n_a += 1
                    _mark_after_trade()
        if has_b and cur_b is not None and i >= 1:
            b_close, b_top, b_ptop, b_ma3, b_pma3 = cur_b
            if b_top is not None and b_ptop is not None and b_ma3 is not None and b_pma3 is not None:
                rise_b = b_top > b_ptop
                if qty_b > 0 and _sell_top_dn and not rise_b:
                    q0 = qty_b
                    sq = q0 * _sell_pct
                    amt = sq * b_close * (1 - _cost)
                    cash_b += amt
                    gain = amt - cost_b * (sq / q0)
                    trades.append({"date": date, "sym": sym_b, "side": "sell", "leg": "B",
                                   "reason": RISK_REASON_SELL, "note": "实体顶未抬高",
                                   "price": round(b_close, 4), "qty": round(sq, 4),
                                   "amount": round(amt, 2), "realized": round(gain, 2)})
                    qty_b = q0 - sq
                    cost_b = cost_b * (qty_b / q0)
                    if qty_b <= 1e-12:
                        qty_b, cost_b = 0.0, 0.0
                    closed += 1
                    realized_all += gain
                    realized_b += gain
                    win += 1 if gain > 0 else 0
                    _mark_after_trade()
                elif qty_b <= 0 and (not _need_ma3_up or b_ma3 > b_pma3) and (not _need_top_up or rise_b):
                    amt = cash_b * _buy_pct             # 该腿可用现金按 buy_pct 下单
                    if amt > 0:
                        qty_b = amt * (1 - _cost) / b_close
                        cost_b = amt
                        cash_b -= amt
                        trades.append({"date": date, "sym": sym_b, "side": "buy", "leg": "B",
                                       "reason": RISK_REASON_BUY, "note": "MA3上行+实体顶抬高",
                                       "price": round(b_close, 4), "qty": round(qty_b, 4),
                                       "amount": round(amt, 2), "realized": None})
                        n_b += 1
                        _mark_after_trade()
        prev_top_a, prev_ma3_a = top_a, m3a
    end_eq = nav[-1]["equity"] if nav else float(capital)
    total = (end_eq / float(capital) - 1) * 100
    days = 0
    if len(rows_a) >= 2:
        days = (datetime.date.fromisoformat(rows_a[-1][0][:10]) - datetime.date.fromisoformat(rows_a[0][0][:10])).days
    years = days / 365
    px = float(rows_a[-1][2]) if rows_a else float(capital)
    px_b = last_b if last_b is not None else px
    # 每腿盈亏 = 该腿已实现 + 当前浮动；两腿各自独立半仓，故 pnl_a + pnl_b 恒等于 end − capital
    pnl_a = realized_a + (qty_a * px - cost_a)
    pnl_b = realized_b + (qty_b * px_b - cost_b)
    float_pnl = (qty_a * px - cost_a) + (qty_b * px_b - cost_b)
    return {
        "trades": trades, "nav": nav,
        "stats": {
            "capital": round(float(capital), 2), "end": round(end_eq, 2),
            "total": round(total, 2), "mdd": round(mdd * 100, 2),
            "ann": round((pow(1 + total / 100, 1 / years) - 1) * 100, 2) if years >= 0.25 else None,
            "buys": sum(1 for t in trades if t["side"] == "buy"),
            "sells": closed,
            "longs": n_a, "shorts": n_b,
            "flips": n_a + n_b,          # 两条腿各自满仓建仓的次数之和
            "closes": closed, "win": win,
            "winrate": round(win / closed * 100, 1) if closed else None,
            "realized": round(realized_all, 2),
            "realized_a": round(realized_a, 2), "realized_b": round(realized_b, 2),
            "pnl": round(end_eq - float(capital), 2),
            "pnl_a": round(pnl_a, 2), "pnl_b": round(pnl_b, 2),
            "ret_a": round(pnl_a / float(capital) * 100, 2) if capital else None,
            "ret_b": round(pnl_b / float(capital) * 100, 2) if capital else None,
            "float_a": round(pnl_a - realized_a, 2), "float_b": round(pnl_b - realized_b, 2),
            "open_qty": round(qty_a, 4), "open_cost": round(px if qty_a else 0.0, 4),
            "short_qty": round(qty_b, 4), "short_cost": round(px_b if qty_b else 0.0, 4),
            "float_pnl": round(float_pnl, 2),
            "pair": True, "sym_a": sym_a, "sym_b": sym_b,
            "full": 0, "half": 1,      # 资金口径标识：half=1 → 双账户各半、各自全额进出（风险档）
            "first": rows_a[0][0][:10] if rows_a else "", "last": rows_a[-1][0][:10] if rows_a else "",
            "n": len(rows_a), "days": days,
        },
    }


def bt_run(rows, ma3, ma5, capital, each, stop_drop=False, fund="batch", strat=None):
    # 逐根重演。rows=[日期,开,收,高,低,量] 升序，ma3/ma5 与之等长（含预热，区间首根即有值）；
    # stop_drop=True 时（仅 A 股）启用「当日跌 4% 硬止损」
    # fund=资金口径，跟着页面策略按钮走，与 K 线周期无关（周期只决定喂进公式的是日K还是分钟K）：
    #   batch=每根买 each 逐根加仓（默认）；full=一次把可用现金全额买入、卖出全清（全额档，另开阴线破 1/5 卖点）；
    #   risk=半额风险档（MA3 上行 + 实体顶抬高，一次打满、顶未抬高即全清），单腿逻辑见 bt_run_risk1
    if fund == "risk":
        return bt_run_risk1(rows, ma3, capital, strat=strat)
    cash, qty, cost = float(capital), 0.0, 0.0
    # 份额比例从表读（缺行退 100%）：买=本次额度的 buy_pct%，卖=持仓的 sell_pct%（100=全平）
    _buy_pct = float(_strat_num(strat, "buy_pct", 100)) / 100.0
    _sell_pct = float(_strat_num(strat, "sell_pct", 100)) / 100.0
    trades, nav = [], []
    peak, mdd, win, closed, realized_all = float(capital), 0.0, 0, 0, 0.0
    long_on = False  # 是否处在「金叉之后、死叉之前」的每日买入区间
    half_done = False  # 本轮持仓是否已经做过一次「减半仓」，每次全部清仓后重置
    for i, r in enumerate(rows):
        date = r[0][:16] if len(r[0]) > 10 else r[0][:10]  # 日K 到日，1 小时K 到分钟
        close = float(r[2])
        m = ma3[i] if i < len(ma3) else None
        top, bot, hgt = bt_box(r)
        ptop = pbot = phgt = None
        if i > 0:
            ptop, pbot, phgt = bt_box(rows[i - 1])
        # 卖出：① MA3 死叉 MA5 当根全清；② A 股当日跌 4% 硬止损；③ 弱势走平箱体——今日实体顶未高于前一日、
        # 实体底也未高于前一日（顶没抬、底还更低）。三种清仓都退出买入区间，按后面「重新入场」条件恢复
        sold = ""
        prev_close = float(rows[i - 1][2]) if i > 0 else None
        prev_m = ma3[i - 1] if i > 0 and i - 1 < len(ma3) else None
        # v17（仅全额档）：阴线 + 实体底跌进上一根实体下 1/5 区间 + MA3 拐头向下 → 当根全平
        bear = (fund == "full" and SR_SELL_BEAR_BOX and i >= 1 and m is not None and prev_m is not None
                and ptop is not None and pbot is not None and close < float(r[1])
                and bot < pbot + (ptop - pbot) * SR_BEAR_FRAC and m < prev_m)
        if bt_dc(ma3, ma5, i):
            sold = "dc"
        elif qty > 0 and stop_drop and prev_close and close <= prev_close * (1 - BT_DROP):
            sold = "drop"
        elif qty > 0 and ptop is not None and top <= ptop and bot <= pbot:
            sold = "weak"
        elif qty > 0 and bear:
            sold = "bear"
        if sold:
            long_on = False
            half_done = False
            if qty > 0:
                q0 = qty
                sq = q0 * _sell_pct
                gain = (close - cost) * sq
                trades.append({"date": date, "side": "sell", "price": round(close, 4),
                               "qty": round(sq, 4), "amount": round(close * sq, 2),
                               "realized": round(gain, 2), "reason": sold})
                cash += close * sq
                qty = q0 - sq
                if qty <= 1e-12:
                    qty, cost = 0.0, 0.0
                closed += 1
                realized_all += gain
                if gain > 0:
                    win += 1
        # 减半仓（两种，每轮持仓只减一次）：
        #   ① half：实体已有一半落进 MA3 线内（MA3 ≥ 实体底 + 半个实体高度，且仍在实体顶之下）+ MA3 仍上行；
        #   ② gb：绿 K（收 < 开）+ 实体顶低于前一根实体顶 + 箱体大部分仍在 MA3 上方（MA3 ≤ 实体底 + 20% 实体高度，
        #      含 MA3 在实体底下方）+ MA3 仍上行——价格还没跌到 MA3 但已走弱，先卖掉当前持仓的一半
        # 全额档全进全出，不保留减半仓（否则「一次全额」会变成部分持仓）
        half = ""
        if (not sold and not half_done and fund != "full" and qty > 0 and m is not None and prev_m is not None
                and m > prev_m):
            if bot + hgt * 0.5 <= m < top:
                half = "half"
            elif (close < float(r[1]) and ptop is not None and top < ptop
                  and m <= bot + BT_PENET * hgt):
                half = "gb"
        if half:
            half_done = True
            hq = qty * 0.5
            gain = (close - cost) * hq
            trades.append({"date": date, "side": "sell", "price": round(close, 4),
                           "qty": round(hq, 4), "amount": round(close * hq, 2),
                           "realized": round(gain, 2), "reason": half})
            cash += close * hq
            qty -= hq
            realized_all += gain
        # 买入：MA3 上穿 MA5 当根起进入买入区间，此后每根都买 each 元（金叉当根记 gc，其后记 add），
        # 现金不足 each 时停手（本金 10 万 ÷ 每次 1 万 = 最多连买 10 根），清仓后再等下一次金叉；卖出当根不买
        gc = (not sold) and bt_gc(ma3, ma5, i)
        # 卖出后重新入场：未死叉（MA3 仍在 MA5 上方）且 MA3 仍上行，同时箱体重新向好——
        # 今日实体底高于「前一根实体底 + 前一根实体高度 × 2/3」。满足即恢复每日买
        resume = (not sold and i > 0 and m is not None and i < len(ma5) and ma5[i] is not None
                  and ma3[i - 1] is not None and m > ma5[i] and m > ma3[i - 1]
                  and pbot is not None and bot > pbot + phgt * BT_RESUME)
        # 区间首根没有「上一根」可比：若首根 MA3 已在 MA5 上方（金叉发生在区间之前），按已在买入区间处理
        was_on = long_on
        if gc or resume or (i == 0 and m is not None and i < len(ma5) and ma5[i] is not None and m > ma5[i]):
            long_on = True
        # 买入硬过滤（金叉/重新入场只是入场开关，实体不合格照样不买）：
        # ① 箱体大部分在 MA3 上方：MA3 ≤ 实体底 + 20% 实体高度，且 MA3 < 实体顶；
        #    且按整根 K 线（最高~最低）算也过半——MA3 不高于（最高+最低）/2
        # ② 今日实体底高于前一根实体底（最底部在抬高）；
        # ③ MA3 必须朝上（当根 MA3 高于前一根），走平或下行不买。任一不满足，当根不买
        hi, lo = float(r[3]), float(r[4])
        body_ok = (m is not None and m <= bot + BT_PENET * hgt and m < top
                   and m <= (hi + lo) / 2)
        lift_ok = pbot is None or bot > pbot
        prev_m2 = prev_m
        # ③ MA3 必须朝上且有斜率：当根 MA3 相对前一根涨幅 ≥ BT_UP（默认 0.5%），
        # 涨幅几乎为 0（如只涨 0.15%）视为走平，与下行一样不买
        up_ok = prev_m2 is None or (m is not None and prev_m2 > 0
                                    and m > prev_m2 and (m / prev_m2 - 1) >= BT_UP)
        # 半份买入（v2.6）：正常买入没过的「中段回踩」——实体落进 MA3 的部分在 20%~45% 之间（40% 判据里那 20%~50% 的空档），
        # 再要求①红 K（收盘 > 开盘，阴线回踩不买）②实体顶高于前一根实体顶 ③MA3 上行且幅度 ≥ 0.5%（趋势朝上明显），
        # 命中则买半份（each/2），reason=hb，图上黄色 B；卖出/减仓当根不买，现金只要求够半份
        hb_ok = (not sold and not half and fund != "full" and long_on and cash >= each * 0.5
                 and m is not None and ptop is not None and prev_m is not None
                 and bot + BT_PENET * hgt < m <= bot + BT_HBODY * hgt
                 and close > float(r[1]) and top > ptop
                 and m > prev_m and (m / prev_m - 1) >= BT_UP)
        # 全额档一次把可用现金打满（cash 归零后天然停手，不会逐根加仓）；其余档仍是每根 each
        have_cash = cash > 0 if fund == "full" else cash >= each
        if not (sold or half) and long_on and body_ok and lift_ok and up_ok and have_cash:
            amt = (cash if fund == "full" else each) * _buy_pct
            add = amt / close
            trades.append({"date": date, "side": "buy", "price": round(close, 4),
                           "qty": round(add, 4), "amount": round(amt, 2),
                           "realized": None,
                           "reason": "gc" if gc else ("back" if (resume and not was_on) else "add")})
            cash -= amt
            cost = (cost * qty + close * add) / (qty + add)
            qty += add
        elif hb_ok:
            amt = each * 0.5 * _buy_pct
            add = amt / close
            trades.append({"date": date, "side": "buy", "price": round(close, 4),
                           "qty": round(add, 4), "amount": round(amt, 2),
                           "realized": None, "reason": "hb"})
            cash -= amt
            cost = (cost * qty + close * add) / (qty + add)
            qty += add
        equity = cash + qty * close  # 净值 = 现金 + 持仓市值（收盘价）
        if equity > peak:
            peak = equity
        dd = equity / peak - 1
        if dd < mdd:
            mdd = dd
        nav.append({"date": date, "equity": round(equity, 2), "pct": round((equity / capital - 1) * 100, 4)})
    end_eq = nav[-1]["equity"] if nav else float(capital)
    total = (end_eq / capital - 1) * 100
    days = 0
    if len(rows) >= 2:
        days = (datetime.date.fromisoformat(rows[-1][0][:10]) - datetime.date.fromisoformat(rows[0][0][:10])).days
    years = days / 365
    px = [float(r[2]) for r in rows]
    return {
        "trades": trades, "nav": nav,
        "stats": {
            "capital": round(float(capital), 2), "end": round(end_eq, 2),
            "total": round(total, 2), "mdd": round(mdd * 100, 2),
            "ann": round((pow(1 + total / 100, 1 / years) - 1) * 100, 2) if years >= 0.25 else None,
            "buys": sum(1 for t in trades if t["side"] == "buy"),
            "sells": closed, "win": win,
            "winrate": round(win / closed * 100, 1) if closed else None,
            "realized": round(realized_all, 2),
            "open_qty": round(qty, 4), "open_cost": round(cost, 4),
            "float_pnl": round((px[-1] - cost) * qty, 2) if qty > 0 else 0.0,
            "first": rows[0][0][:10] if rows else "", "last": rows[-1][0][:10] if rows else "",
            "n": len(rows), "days": days,
        },
    }


def bt_run_risk1(rows, ma3, capital, strat=None):
    # 半额风险档的单腿重演（两条腿各调一次，各自一份本金）：
    #   买入 —— 当根 MA3 高于前一根（趋势向上）且当根实体顶（开收较高者）高于前一根实体顶 → 空仓时一次打满；
    #   卖出 —— 当根实体顶 ≤ 前一根实体顶（第二根没再抬高）→ 有仓时全部卖出，不等破均线。
    # 不看 MA5/MA20/MA85，与分钟档 bt_run_pair_half 同一口径；买卖各扣成本。输出契约与 bt_run 一致。
    # 开关从 strategies 表读（与分钟档同一份），缺行时退回三条全开
    _need_ma3_up = _strat_on(strat, "buy_ma3_up", True)
    _need_top_up = _strat_on(strat, "buy_top_up", True)
    _sell_top_dn = _strat_on(strat, "sell_top_dn", True)
    _cost = float(_strat_num(strat, "cost", SR_COST))
    # 份额比例从表读：买=该腿可用现金的 buy_pct%，卖=持仓的 sell_pct%（100=打满/全平）
    _buy_pct = float(_strat_num(strat, "buy_pct", 100)) / 100.0
    _sell_pct = float(_strat_num(strat, "sell_pct", 100)) / 100.0
    cash, qty, cost = float(capital), 0.0, 0.0
    trades, nav = [], []
    peak, mdd, win, closed, realized_all = float(capital), 0.0, 0, 0, 0.0
    prev_top = prev_m = None
    for i, r in enumerate(rows):
        date = r[0][:16] if len(r[0]) > 10 else r[0][:10]
        close = float(r[2])
        top, _bot, _hgt = bt_box(r)
        m = ma3[i] if i < len(ma3) else None
        if i >= 1 and m is not None and prev_m is not None and prev_top is not None:
            rise = top > prev_top
            if qty > 0 and _sell_top_dn and not rise:
                q0 = qty
                sq = q0 * _sell_pct
                amt = sq * close * (1 - _cost)
                cash += amt
                gain = amt - cost * (sq / q0)
                trades.append({"date": date, "side": "sell", "price": round(close, 4),
                               "qty": round(sq, 4), "amount": round(amt, 2),
                               "realized": round(gain, 2), "reason": RISK_REASON_SELL,
                               "note": "实体顶未抬高"})
                qty = q0 - sq
                cost = cost * (qty / q0)
                if qty <= 1e-9:
                    qty, cost = 0.0, 0.0
                closed += 1
                realized_all += gain
                win += 1 if gain > 0 else 0
            elif qty <= 0 and (not _need_ma3_up or m > prev_m) and (not _need_top_up or rise) and cash > 0:
                amt = cash * _buy_pct                    # 该腿可用现金按 buy_pct 下单（100=打满该腿本金）
                add = amt * (1 - _cost) / close
                trades.append({"date": date, "side": "buy", "price": round(close, 4),
                               "qty": round(add, 4), "amount": round(amt, 2),
                               "realized": None, "reason": RISK_REASON_BUY,
                               "note": "MA3上行+实体顶抬高"})
                cash, cost, qty = cash - amt, amt, add
        prev_top, prev_m = top, m
        equity = cash + qty * close
        if equity > peak:
            peak = equity
        mdd = min(mdd, equity / peak - 1)
        nav.append({"date": date, "equity": round(equity, 2),
                    "pct": round((equity / float(capital) - 1) * 100, 4)})
    end_eq = nav[-1]["equity"] if nav else float(capital)
    total = (end_eq / float(capital) - 1) * 100
    days = 0
    if len(rows) >= 2:
        days = (datetime.date.fromisoformat(rows[-1][0][:10]) - datetime.date.fromisoformat(rows[0][0][:10])).days
    years = days / 365
    px = float(rows[-1][2]) if rows else float(capital)
    return {
        "trades": trades, "nav": nav,
        "stats": {
            "capital": round(float(capital), 2), "end": round(end_eq, 2),
            "total": round(total, 2), "mdd": round(mdd * 100, 2),
            "ann": round((pow(1 + total / 100, 1 / years) - 1) * 100, 2) if years >= 0.25 else None,
            "buys": sum(1 for t in trades if t["side"] == "buy"),
            "sells": closed, "win": win,
            "winrate": round(win / closed * 100, 1) if closed else None,
            "realized": round(realized_all, 2),
            "open_qty": round(qty, 4), "open_cost": round(cost, 4),
            "float_pnl": round((px - cost) * qty, 2) if qty > 0 else 0.0,
            "first": rows[0][0][:10] if rows else "", "last": rows[-1][0][:10] if rows else "",
            "n": len(rows), "days": days,
        },
    }


def _bt_day_legs(rows_a, ind_a, sym_a, mkt_a, rows_b, ind_b, sym_b, mkt_b, capital, each,
                 full=False, half=False, strat=None):
    # 日档的两条腿（对应 fanshou.html 上下两张图）：各自独立重演，买卖点各画在自己的图上。
    # 资金口径 fund 跟随页面策略按钮，与 K 线周期无关（周期只把该周期的K线涨跌喂进同一套公式）：
    #   batch=每根 each 逐根加仓；full=一次全额买入/全清（另开阴线破 1/5 卖点）；
    #   risk=半额风险档：两条腿各拿一半本金（capital/2），MA3 上行+实体顶抬高一次打满、顶未抬高即全清。
    fund = "full" if full else ("risk" if half else "batch")
    leg_cap = float(capital) / 2 if fund == "risk" else float(capital)
    ra = bt_run(rows_a, ind_a.get("ma3") or [], ind_a.get("ma5") or [], leg_cap, each, mkt_a == "a", fund, strat)
    rb = bt_run(rows_b, ind_b.get("ma3") or [], ind_b.get("ma5") or [], leg_cap, each, mkt_b == "a", fund, strat)
    trades = ([dict(t, sym=sym_a, leg="A") for t in ra["trades"]]
              + [dict(t, sym=sym_b, leg="B") for t in rb["trades"]])
    sa, sb = ra["stats"], rb["stats"]
    pnl_a = float(sa["end"]) - leg_cap
    pnl_b = float(sb["end"]) - leg_cap
    # 两腿等权合并：batch/full 每腿各一份本金 → 取平均；risk 每腿只有半份本金 → 两腿合计即总盈亏
    scale = float(capital) / (2 * leg_cap)
    # 组合净值：以 A 的时间轴为准，B 缺该日（停牌/上市日不同）沿用上一根的权益
    bmap = {n["date"]: n["equity"] for n in rb["nav"]}
    nav, last_b, peak, mdd = [], leg_cap, float(capital), 0.0
    for n in ra["nav"]:
        last_b = bmap.get(n["date"], last_b)
        e = (n["equity"] + last_b) / (2 * leg_cap) * float(capital)
        peak = max(peak, e)
        mdd = min(mdd, e / peak - 1)
        nav.append({"date": n["date"], "equity": round(e, 2),
                    "pct": round((e / float(capital) - 1) * 100, 4)})
    pnl = (pnl_a + pnl_b) * scale
    total = pnl / float(capital) * 100
    closed = (sa.get("sells") or 0) + (sb.get("sells") or 0)
    win = (sa.get("win") or 0) + (sb.get("win") or 0)
    days = 0
    if len(rows_a) >= 2:
        days = (datetime.date.fromisoformat(rows_a[-1][0][:10]) - datetime.date.fromisoformat(rows_a[0][0][:10])).days
    years = days / 365
    return {
        "trades": trades, "nav": nav,
        "stats": {
            "capital": round(float(capital), 2), "end": round(float(capital) + pnl, 2),
            "total": round(total, 2), "mdd": round(mdd * 100, 2),
            "ann": round((pow(1 + total / 100, 1 / years) - 1) * 100, 2) if years >= 0.25 else None,
            "buys": sum(1 for t in trades if t["side"] == "buy"),
            "sells": closed, "win": win,
            "winrate": round(win / closed * 100, 1) if closed else None,
            "realized": round(((sa.get("realized") or 0) + (sb.get("realized") or 0)) * scale, 2),
            "realized_a": sa.get("realized"), "realized_b": sb.get("realized"),
            "pnl": round(pnl, 2), "pnl_a": round(pnl_a, 2), "pnl_b": round(pnl_b, 2),
            "ret_a": round(pnl_a / leg_cap * 100, 2), "ret_b": round(pnl_b / leg_cap * 100, 2),
            "float_a": sa.get("float_pnl"), "float_b": sb.get("float_pnl"),
            "float_pnl": round(((sa.get("float_pnl") or 0) + (sb.get("float_pnl") or 0)) * scale, 2),
            "open_qty": sa.get("open_qty"), "open_cost": sa.get("open_cost"),
            "short_qty": sb.get("open_qty"), "short_cost": sb.get("open_cost"),
            "longs": sa.get("buys"), "shorts": sb.get("buys"),
            "flips": 0, "closes": closed,
            # day_bt=1：日档两条腿各自跑按钮档位的策略（不是 bt_run_pair 的跨标的换手）；day_fund 回传资金口径
            "pair": True, "day_bt": 1, "day_fund": fund, "sym_a": sym_a, "sym_b": sym_b,
            "first": sa.get("first"), "last": sa.get("last"),
            "n": len(rows_a), "days": days,
        },
    }


# 取数 + 引擎分派的唯一实现：反手页 /api/backtest?tf=sr5&pair= 与飞书推送都只调它。
# 参数（src / 档位 / 周期 / 上下标的 / 时间范围）完全一致时，两边必然得到同一份买卖点——
# 推送不再自己按固定根数另算一遍，页面画出什么点，飞书就推什么点。
# mode: full=全额&趋势安全 / batch=分批&止损反手&安全 / half=半额&止损反手&风险
async def bt_pair_calc(sym_a, sym_b, p, start="", end="", src="", capital=100000.0,
                       each=10000.0, mode="batch"):
    # 规则一律以 strategies 表为准（同一份表驱动页面与提醒）：mode 就是表里的 id，
    # 表里没有这一档时 strat=None，引擎退回模块级 SR_* 常量兑底
    strat = _strategy_get(mode)
    if strat and strat.get("each"):
        each = float(strat["each"])
    d = await kline(sym_a, p, SR_LIMITS[p], start, end, src)
    if d.get("error"):
        return {"error": d.get("error")}
    rows = d.get("klines") or []
    if p != "day":  # 分钟K 标签统一到 "YYYY-MM-DD HH:MM"（与页面同一套行标识）
        rows = [[bt_lab(r[0])] + list(r[1:]) for r in rows]
    if len(rows) < 3:
        return {"error": "区间内 K 线不足（落在周末/停牌或超出行情源可回溯范围），请换个区间"}
    ind = d.get("ind") or {}
    if p == "day":
        # 日档：两条腿各自按按钮档位独立重演（与页面同一个 _bt_day_legs）
        db = await kline(sym_b, "day", SR_LIMITS["day"], start, end)
        rows_b = db.get("klines") or []
        if len(rows_b) < 3:
            return {"error": f"反向标的 {sym_b} 在该区间取不到日K，请检查代码或换个周期"}
        ind_b = db.get("ind") or {}
        res = _bt_day_legs(rows, ind, sym_a, _mkt_of(sym_a), rows_b, ind_b, sym_b, _mkt_of(sym_b),
                           capital, each, full=(mode == "full"), half=(mode == "half"), strat=strat)
    else:
        db = await kline(sym_b, p, SR_LIMITS[p], start, end, src)
        rows_b = db.get("klines") or []
        rows_b = [[bt_lab(r[0])] + list(r[1:]) for r in rows_b]
        if len(rows_b) < 3:
            return {"error": f"反向标的 {sym_b} 在该区间取不到分钟K，请检查代码或换个周期"}
        ind_b = db.get("ind") or {}
        if mode == "half" or str((strat or {}).get("engine") or "") == "pair_half":
            res = bt_run_pair_half(rows, rows_b, sym_a, sym_b, capital,
                                   ind.get("ma3") or [], ind_b.get("ma3") or [], strat=strat)
        else:
            res = bt_run_pair(rows, rows_b, sym_a, sym_b, capital,
                              ind.get("ma5") or [], ind.get("ma85") or [],
                              ind_b.get("ma5") or [], ind_b.get("ma85") or [],
                              ind.get("ma20") or [], ind_b.get("ma20") or [],
                              full=(mode == "full"),
                              ma3_a=ind.get("ma3") or [], ma3_b=ind_b.get("ma3") or [], strat=strat)
    return {"res": res, "rows_a": rows, "rows_b": rows_b, "ind_a": ind, "ind_b": ind_b}


@app.get("/api/backtest")
async def backtest(symbol: str = Query(...), start: str = "", end: str = "",
                   capital: float = 100000.0, each: float = 10000.0,
                   name: str = "", save: bool = True, tf: str = "day", p: str = "", pair: str = "",
                   full: bool = False, half: bool = False, src: str = ""):
    if capital <= 0 or each <= 0:
        return {"error": "本金与单次买入金额需大于 0"}
    st_tf = BT_STRATS.get(tf)
    if not st_tf:
        return {"error": "策略类型只支持 day（日k占Ma3）/ m60（1小时k占Ma3）/ sr5（5分钟k止损反手）"}
    if tf == "sr5" and p:  # 策略页可在 1/5/15/30/60 分钟间切换，这里按传入周期覆盖默认 m5
        if p not in SR_LIMITS:
            return {"error": "止损反手的 K 线周期只支持 m1 / m5 / m15 / m30 / m60 / day"}
        st_tf = {"period": p, "label": f"止损反手（{p}）", "limit": SR_LIMITS[p]}
    d = await kline(symbol, st_tf["period"], st_tf["limit"], start, end, src)  # 复用 kline 取数口径（含均线预热与区间切片）；src 决定美股分钟K走哪个源
    if d.get("error"):
        return d
    rows = d.get("klines") or []
    if st_tf["period"] != "day":  # 分钟K 标签统一到 "YYYY-MM-DD HH:MM"，bt_run 与图面都用它当行标识
        rows = [[bt_lab(r[0])] + list(r[1:]) for r in rows]
    if len(rows) < 3:
        return {"error": "区间内 K 线不足（落在周末/停牌或超出行情源可回溯范围），请换个区间"}
    ind = d.get("ind") or {}
    if tf == "sr5" and pair:
        # 跨标的（页面所有分钟档与日档都在这里）：取数窗口与引擎分派一律走 bt_pair_calc，
        # 与飞书推送共用同一份实现——src/档位/周期/上下标的/时间范围相同就逐点一致
        calc = await bt_pair_calc(symbol, pair, st_tf["period"], start, end, src, capital, each,
                                  "half" if half else ("full" if full else "batch"))
        if calc.get("error"):
            return {"error": calc.get("error")}
        res, rows, ind = calc["res"], calc["rows_a"], calc["ind_a"]
    elif tf == "sr5":  # 单标的旧路径（只能持多/空一边，不买反向标的）；页面跨标的走的是 bt_run_pair
        res = bt_run_sr(rows, capital)
    else:
        # 单标的旧路径：门禁仍走 bt_run 写死的 MA3/MA5 口径，但份额比例照样读表（缺行退 100%）
        res = bt_run(rows, ind.get("ma3") or [], ind.get("ma5") or [], capital, each,
                     _mkt_of(symbol) == "a", strat=_strategy_get("half" if half else ("full" if full else "batch")))
    # 回测用 MA3/MA5 判信号（MA3 金叉 MA5 + 实体占上 MA3），图面另叠 MA3/MA5/MA20/MA85 四条均线供对照
    res.update({"symbol": symbol, "period": st_tf["period"], "tf": tf, "strat": st_tf["label"],
                "pair": pair,
                "klines": rows,
                "ma3": ind.get("ma3") or [],
                "ind": {k: ind.get(k) or [] for k in ("ma3", "ma5", "ma20", "ma85")}})
    if save:  # 每次回测自动落一条记录（供「回测记录」翻阅），落库失败不影响本次结果
        st0 = res.get("stats") or {}
        snap = {"symbol": symbol, "name": name or symbol, "tf": tf, "strat": st_tf["label"],
                "start": start or st0.get("first", ""), "end": end or st0.get("last", ""),
                "capital": float(capital), "each": float(each),
                # 快照只留画图要用的前5列（日期/开/收/高/低），去掉成交量缩体积
                "klines": [[r[0], r[1], r[2], r[3], r[4]] for r in rows],
                "ind": res["ind"], "trades": res["trades"], "nav": res["nav"], "stats": st0}
        try:
            rid, created = _bt_save(snap, json.dumps(snap, ensure_ascii=False))
            res["rec"] = {"id": rid, "created": created}
        except Exception:
            res["rec"] = None
    return res


# ---------- 回测记录：存/取快照供「回测记录」展示（只读自身表，与 orders/orders_live 无关） ----------
def _bt_save(snap, payload):
    # 同参数（策略+标的+区间+本金+每次买入）重复回测覆盖上一条，避免记录列表被重复项刷满
    ts = datetime.datetime.now().strftime(TS_FMT)
    con = _conn()
    try:
        with con:
            old = con.execute(
                "SELECT id FROM backtests WHERE symbol=? AND start=? AND end=? AND capital=? AND each=? AND tf=? "
                "ORDER BY id DESC LIMIT 1",
                (snap["symbol"], snap["start"], snap["end"], snap["capital"], snap["each"],
                 snap.get("tf") or "day")).fetchone()
            if old:
                con.execute("UPDATE backtests SET name=?, tf=?, created=?, payload=? WHERE id=?",
                            (snap["name"], snap.get("tf") or "day", ts, payload, old["id"]))
                return old["id"], ts
            cur = con.execute(
                "INSERT INTO backtests (symbol, name, start, end, capital, each, tf, created, payload) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (snap["symbol"], snap["name"], snap["start"], snap["end"],
                 snap["capital"], snap["each"], snap.get("tf") or "day", ts, payload))
            return cur.lastrowid, ts
    finally:
        con.close()


@app.get("/api/backtests")
async def bt_records(limit: int = 200):
    # 列表只返回摘要（payload 里的 K 线大 JSON 不返回），点开某条再取详情
    con = _conn()
    try:
        rows = con.execute("SELECT id, symbol, name, start, end, capital, each, tf, created, payload "
                           "FROM backtests ORDER BY created DESC, id DESC LIMIT ?",
                           (max(1, min(limit, 500)),)).fetchall()
    finally:
        con.close()
    items = []
    for r in rows:
        try:
            st = (json.loads(r["payload"]) or {}).get("stats") or {}
        except Exception:
            st = {}
        tf = r["tf"] or "day"
        items.append({"id": r["id"], "symbol": r["symbol"], "name": r["name"],
                      "start": r["start"], "end": r["end"], "created": r["created"],
                      "capital": r["capital"], "each": r["each"], "tf": tf,
                      "strat": (BT_STRATS.get(tf) or {}).get("label", BT_STRATS["day"]["label"]),
                      "stats": st})
    return {"items": items}


@app.get("/api/backtests/{rid}")
async def bt_record(rid: int):
    con = _conn()
    try:
        r = con.execute("SELECT id, symbol, name, start, end, capital, each, tf, created, payload "
                        "FROM backtests WHERE id=?", (rid,)).fetchone()
    finally:
        con.close()
    if not r:
        return {"error": "记录不存在（可能已被删除）"}
    try:
        data = json.loads(r["payload"])
    except Exception:
        return {"error": "记录内容已损坏，删掉重新回测即可"}
    ind = data.get("ind") or {}
    if "ma20" not in ind:  # 旧快照只存了 ma125，图面已改画 MA20：用快照收盘价补算（区间内无预热，前 19 根无值）
        cs = [float(x[2]) for x in (data.get("klines") or [])]
        ind["ma20"] = [round(sum(cs[i - 19:i + 1]) / 20, 4) if i >= 19 else None for i in range(len(cs))]
        data["ind"] = ind
    tf = r["tf"] or "day"
    return {"id": r["id"], "symbol": r["symbol"], "name": r["name"], "start": r["start"],
            "end": r["end"], "capital": r["capital"], "each": r["each"],
            "created": r["created"], "tf": tf,
            "strat": (BT_STRATS.get(tf) or {}).get("label", BT_STRATS["day"]["label"]),
            "data": data}


@app.delete("/api/backtests/{rid}")
async def bt_record_del(rid: int):
    con = _conn()
    try:
        with con:
            n = con.execute("DELETE FROM backtests WHERE id=?", (rid,)).rowcount
    finally:
        con.close()
    return {"deleted": n}


@app.get("/api/minute")
async def minute(symbol: str = Query(...)):
    if symbol.startswith("us"):
        return await us_minute(symbol)
    try:
        d = (await get_json(f"{WEB}/minute/query?code={symbol}"))["data"][symbol]
        m = d["data"]  # {"data": ["0930 price vol amount", ...], "date": "..."}
        return {"symbol": symbol, "quote": d.get("qt", {}).get(symbol, []), "date": m["date"], "points": m["data"]}
    except HTTPException:  # 腾讯被 WAF 挑战：降级东财分时（复用美股分时的换算口径，quote[4]=昨收供前端画基准线）
        data = await _em_trends(_em_secid(symbol))
        tr = (data or {}).get("trends") or []
        if not tr:
            raise HTTPException(502, "分时上游均不可用，请稍后刷新")
        pts, cv, ca = [], 0.0, 0.0
        for line in tr:
            a = line.split(",")  # 时间,开,收,高,低,量,额,均价
            cv += float(a[5])
            ca += float(a[6])
            pts.append(f"{a[0][11:13]}{a[0][14:16]} {a[2]} {cv:.0f} {ca:.3f}")
        return {"symbol": symbol,
                "quote": ["200", "", symbol[2:], tr[-1].split(",")[2], str(data.get("prePrice") or "")],
                "date": tr[0][:10], "points": pts}


@app.get("/api/search")
async def search(q: str = Query(...)):
    d = await get_json(f"{EM_SUGGEST}?input={quote(q)}&type=14&count=10&token={EM_TOKEN}")
    rows = (d.get("QuotationCodeTable") or {}).get("Data") or []
    # 东财市场码→腾讯前缀：0=深 1=沪 116=港股；105=纳斯达克 106=纽交所 107=美交所(AMEX/ETF)，统一走 us 前缀
    mkt = {"0": "sz", "1": "sh", "105": "us", "106": "us", "107": "us", "116": "hk"}
    items = []
    for r in rows:
        m, _, code = r.get("QuoteID", "").partition(".")
        if code and m in mkt:
            items.append({"symbol": mkt[m] + code, "name": r.get("Name", ""), "code": code})
    return {"items": items[:8]}


@app.get("/api/cards")
async def cards_get(scope: str = "hist", as_of: str = ""):
    con = _conn()
    _promote_bought_cards(con, scope, _norm_asof(as_of))  # hist 视点驱动/live 每日游标，函数注释有口径分叉
    rows = con.execute(f"SELECT symbol, name, period, pair FROM {_tbl(scope, 'cards')} ORDER BY pos").fetchall()
    con.close()
    return {"cards": [dict(r) for r in rows]}


@app.get("/api/holdings")
async def holdings_get(scope: str = "hist", as_of: str = ""):
    # as_of：历史回放视点（YYYY-MM-DD 或 YYYY-MM-DD HH:MM）；只给日期按当天 23:59 含全天，
    # 用于回看某日的持仓——该日之后下的单不出现（如27号买的仓，26号视点里不存在；
    # 此截断天然保证「检索买入日之前的日期看不到该仓」），买入当天即显示，T+1 只锁卖出按钮；
    # 视点当天的卖出次日才生效（defer_today_sell）：份额/收益照卖前显示，可卖仍扣当日已卖
    a = _norm_asof(as_of)
    con = _conn()
    splits = await _splits_for(con, scope)  # 合股/分股事件：跨过生效日的持仓自动换股本基准（市值不变）
    pos, _, _ = _replay(con, scope=scope, as_of=a, splits=splits, defer_today_sell=True)
    con.close()
    out = []
    for s, p in pos.items():
        if p["shares"] <= 1e-9:
            continue
        # 视点扫描判断：结束日期之前（含当天）没有该股任何买入流水的，直接不返回该股持仓——
        # 例：3-7 买入的个股，视点 3-6 时 orders 里查无买入记录，前端就不显示它的持仓。
        # 截断重演已天然保证此不变量，这里钉成显式判断，防后续改动破坏该口径
        if a is not None and not (p["buy_ts"] and p["buy_ts"] <= a):
            continue
        out.append({"symbol": s, "name": p["name"], "shares": round(p["shares"], 6), "cost": round(p["cost"], 6),
                    "sellable": round(max(0.0, p["shares"] - (0 if _is_t0(s) else p["bought_today"]) - p["sold_today"]), 6),
                    "buy_ts": p["buy_ts"]})
    return {"holdings": out}


@app.get("/api/orders")
async def orders_get(scope: str = "hist", as_of: str = ""):
    # as_of：历史回放视点（同 /api/holdings）——订单列表与已实现收益都只含该时点前的流水：
    # 回看18号之前的视点看不到18号下的单（及之后卖出落的袋）；realized 按视点重演推导，
    # 视点当天的卖出次日才计入已实现（与持仓「卖出次日生效」同口径）
    a = _norm_asof(as_of)
    con = _conn()
    sql = f"SELECT id, symbol, name, side, price, qty, ts FROM {_tbl(scope, 'orders')}"
    args = ()
    if a:
        sql += " WHERE ts <= ?"
        args = (a,)
    rows = con.execute(sql + " ORDER BY ts, id", args).fetchall()
    splits = await _splits_for(con, scope)  # 已实现收益同样要跨事件重演：合股后卖出的成本基准已换算
    _, realized, _ = _replay(con, scope=scope, as_of=a, splits=splits, defer_today_sell=True)
    con.close()
    # 买入行 realized 为 null（收益由持仓浮动盈亏表达）；realized_total 供抽屉「全部收益=已实现+浮动」
    return {"orders": [{**dict(r), "realized": realized.get(r["id"])} for r in rows],
            "realized_total": round(sum(realized.values()), 2)}


def _require_ui(request: Request):
    # 只允许看盘页面写交易流水：前端 sendJSON 统一带 X-Fund-UI: 1，本地脚本/自动化默认拿不到这个头。
    # 起因是 2026-11-13 晚有一批脚本直接 POST /api/orders，把 11 条历史单静默写进 orders（含方向被改的
    # usSOXS 与重复的 usSOXL），用户发现 10-30 同时出现做多与做空。校验从机制上堵死非人工写账本。
    if not request or request.headers.get("x-fund-ui") != "1":
        raise HTTPException(403, "只允许在看盘页面上操作订单。如果你的看盘页面开了一阵没刷新，请按 Ctrl+F5 重新加载后再操作（新页面才会带上写操作凭证）")


def _audit(request, action, scope, detail, result="ok"):
    # 写操作流水（只增不改）：谁在什么时候对哪个视图做了什么。写失败只吞异常，不影响主流程
    try:
        con = _conn()
        with con:
            con.execute("INSERT INTO orders_audit (ts, action, scope, detail, ip, ua, result) VALUES (?,?,?,?,?,?,?)",
                        (datetime.datetime.now().strftime(TS_FMT), action, scope,
                         json.dumps(detail, ensure_ascii=False),
                         (request.client.host if request and request.client else ""),
                         (request.headers.get("user-agent") or "")[:200], result))
        con.close()
    except Exception:
        pass


@app.post("/api/orders")
async def orders_post(payload: dict, request: Request, scope: str = "hist"):
    _require_ui(request)
    sym = str(payload.get("symbol") or "").strip()
    side = str(payload.get("side") or "").strip().lower()
    try:
        price, qty = float(payload.get("price")), float(payload.get("qty"))
    except (TypeError, ValueError):
        raise HTTPException(400, "price/qty 必须是数字")
    ts = _norm_ts(payload.get("ts")) or datetime.datetime.now().strftime(TS_FMT)
    if ts > datetime.datetime.now().strftime(TS_FMT):
        raise HTTPException(400, "成交时间不能晚于现在（未来时间的单会提前占用可卖份额）")
    if not sym.startswith(("sh", "sz", "hk", "us")):
        raise HTTPException(400, "symbol 前缀只支持 sh/sz/hk/us")
    if side not in ("buy", "sell"):
        raise HTTPException(400, "side 只支持 buy/sell")
    if not (price > 0 and qty > 0):
        raise HTTPException(400, "price/qty 必须大于 0")
    con = _conn()
    # 重复单拦截：同标的/方向/价格/数量/日期，且 10 分钟内刚录过一笔完全相同的，判为重复提交直接拒。
    # 历史事故：10-28 23:50~23:56 日盈 200x2、三星 200x2、银行ETF 7000x2 三组完全重复单被照收，
    # 持仓凭空翻倍、成本被摊薄，用户看到“持仓比我实际多”、“亏得离谱”，误以为是系统乱改账本
    dup = con.execute(
        f"SELECT id, created_at FROM {_tbl(scope, 'orders')} WHERE symbol=? AND side=? AND ts=? "
        f"AND ABS(price-?) < 1e-6 AND ABS(qty-?) < 1e-6 "
        f"AND created_at >= datetime('now', 'localtime', '-10 minutes')",
        (sym, side, ts, price, qty)).fetchone()
    if dup:
        con.close()
        _audit(request, "dup-reject", scope, {"symbol": sym, "side": side, "price": price, "qty": qty, "ts": ts, "dup_id": dup["id"]}, "rejected")
        raise HTTPException(409, f"重复订单：{ts[:10]} 刚已录过一笔完全相同的{'买入' if side == 'buy' else '卖出'} {sym} {qty:g} 股 @{price:g}（id={dup['id']}），本次未写入。确实要再记一笔请改数量或价格")
    name = str(payload.get("name") or "").strip()
    if not name:  # 名称快照：卡片表 → 同代码最近一笔流水 → 代码本身，逐层兜底
        c = con.execute(f"SELECT name FROM {_tbl(scope, 'cards')} WHERE symbol=?", (sym,)).fetchone()
        if c:
            name = c["name"]
        else:
            o = con.execute(f"SELECT name FROM {_tbl(scope, 'orders')} WHERE symbol=? ORDER BY ts DESC, id DESC LIMIT 1",
                             (sym,)).fetchone()
            name = o["name"] if o else sym
    splits = await _splits_for(con, scope)  # 卖出校验/已实现收益按合股换算后的股本基准重演
    if side == "sell":
        # 卖出上限按「该单业务时点 ts」重演校验（hist 气泡 ts=回放结束日期、手填补录历史单同理）：
        # 不能按当前全量持仓算——回看视点时的持仓与现在不同，超视点持仓的卖出会插队卖超
        p = _replay(con, scope=scope, as_of=ts, splits=splits)[0].get(sym) or {"shares": 0.0, "bought_today": 0.0}
        avail = p["shares"] if _is_t0(sym) else p["shares"] - p["bought_today"]
        if qty > avail + 1e-9:
            con.close()
            tip = "" if _is_t0(sym) or p["bought_today"] <= 1e-9 else "（A股当日买入次日可卖）"
            raise HTTPException(400, f"卖出数量超过可卖，{ts[:10]} 时可卖 {avail:g}{tip}")
        old_conflicts = []  # 存量卖超坏账 id 集合（正常数据为空），供插入后对比——只回滚「新增」的冲突
        _replay(con, scope=scope, splits=splits, conflict_list=old_conflicts)
        old_ids = {c["id"] for c in old_conflicts}
    with con:
        cur = con.execute(f"INSERT INTO {_tbl(scope, 'orders')} (symbol, name, side, price, qty, ts, created_at) "
                          f"VALUES (?, ?, ?, ?, ?, ?, ?)",
                          (sym, name, side, price, qty, ts, datetime.datetime.now().strftime(TS_FMT)))
    oid = cur.lastrowid
    if side == "sell":
        # 时序兜底：落在历史时点的卖出可能挤占其后已录卖出的份额（或自身卖超），插入后全量重演即现冲突——回滚拒单。
        # 只比较「插入前没有的」冲突 id：存量坏账不误伤新单；买入只会缓解冲突，无需兜底
        new_conflicts = []
        _replay(con, scope=scope, splits=splits, conflict_list=new_conflicts)
        conflict = next((c for c in new_conflicts if c["id"] not in old_ids), None)
        if conflict:
            with con:
                con.execute(f"DELETE FROM {_tbl(scope, 'orders')} WHERE id=?", (oid,))
            con.close()
            raise HTTPException(400, f"卖出将超过持仓：{conflict['name']} {conflict['ts']} 的卖出将超过当时可卖，请调小数量")
    realized = _replay(con, scope=scope, splits=splits)[1].get(oid)
    con.close()
    _audit(request, "create", scope, {"id": oid, "symbol": sym, "side": side, "price": price, "qty": qty, "ts": ts})
    return {"ok": True, "order": {"id": oid, "symbol": sym, "name": name, "side": side,
                                  "price": price, "qty": qty, "ts": ts}, "realized": realized}


@app.get("/api/orders/audit")
async def orders_audit_list(limit: int = 100):
    # 订单写操作审计（倒序）：回答“这一单是谁、什么时候、从哪写进来的”，不参与任何账本计算
    con = _conn()
    rows = con.execute("SELECT * FROM orders_audit ORDER BY id DESC LIMIT ?", (max(1, min(limit, 1000)),)).fetchall()
    con.close()
    return {"audit": [dict(r) for r in rows]}


@app.delete("/api/orders")
async def orders_clear(request: Request, scope: str = "hist"):
    _require_ui(request)
    # 一键清空：hist + live 两张流水表一并删光（用户要求全局清空——曾发生只清 live 后 hist 回放表残留
    # 旧流水、回放视点仍显示旧收益的事故）；持仓清零、收益归 0、可用资金回到本金（皆为流水重演派生，不落库）；
    # 整表连删不会产生卖超坏账，无需 orders_delete 的删除被依赖预检；卡片与流水独立不受影响
    con = _conn()
    n = 0
    with con:
        for t in ("orders", "orders_live"):
            cur = con.execute(f"DELETE FROM {t}")
            n += cur.rowcount
    con.close()
    _audit(request, "clear", scope, {"deleted": n})
    return {"deleted": n}


@app.delete("/api/orders/{oid}")
async def orders_delete(oid: int, request: Request, scope: str = "hist"):
    _require_ui(request)
    con = _conn()
    if not con.execute(f"SELECT 1 FROM {_tbl(scope, 'orders')} WHERE id=?", (oid,)).fetchone():
        con.close()
        raise HTTPException(404, "记录不存在")
    splits = await _splits_for(con, scope)
    # 只拒「本次删除新造成」的卖超：存量坏账（历史遗留/重复录入）不该让任何单都删不掉——
    # 早先拿绝对冲突判，库里一旦有坏账就死锁，连清坏账本身都做不到
    before, after = [], []
    _replay(con, scope=scope, splits=splits, conflict_list=before)
    _replay(con, exclude_id=oid, scope=scope, splits=splits, conflict_list=after)
    before_ids = {c["id"] for c in before}
    conflict = next((c for c in after if c["id"] not in before_ids), None)
    if conflict:  # 删掉这笔买入会让后续某笔卖出卖超：拒删并点名那笔卖出
        con.close()
        raise HTTPException(400, f"删除被依赖：{conflict['name']} {conflict['ts']} 的卖出将超过可卖持仓，请先删除该笔卖出")
    with con:
        con.execute(f"DELETE FROM {_tbl(scope, 'orders')} WHERE id=?", (oid,))
    con.close()
    _audit(request, "delete", scope, {"id": oid})
    return {"ok": True}


@app.delete("/api/holdings/{symbol}")
async def holdings_delete(symbol: str, request: Request, scope: str = "hist"):
    _require_ui(request)
    # 持仓无独立表（由流水重演推导），删除=清掉该标的全部买卖流水：买卖一并消失，重演不会
    # 产生卖超坏账；卡片与流水独立不受影响；已实现收益随卖出流水一起消失（不分回放视点，全删）
    con = _conn()
    n = con.execute(f"SELECT COUNT(*) AS c FROM {_tbl(scope, 'orders')} WHERE symbol=?", (symbol,)).fetchone()["c"]
    if not n:
        con.close()
        raise HTTPException(404, "该标的无买卖流水")
    with con:
        con.execute(f"DELETE FROM {_tbl(scope, 'orders')} WHERE symbol=?", (symbol,))
    con.close()
    _audit(request, "delete-holding", scope, {"symbol": symbol, "deleted": n})
    return {"ok": True, "deleted": n}


@app.get("/api/quotes")
async def quotes(symbols: str = Query(...)):
    # 腾讯批量报价：qt.gtimg.cn 逗号分隔一次取多个标的（GBK 文本），f[3]=现价 f[4]=昨收
    out = {}
    syms = [s.strip() for s in symbols.split(",") if s.strip()]
    for i in range(0, len(syms), 40):  # 分批防 URL 过长
        txt = await get_text(QT + ",".join(syms[i:i + 40]), gbk=True)
        for line in txt.split(";"):
            if "=" not in line or '\"' not in line:
                continue
            var, _, rest = line.partition("=")
            f = rest.split('"')[1].split("~")
            sym = var.strip().removeprefix("v_")
            if len(f) > 4 and f[3] and f[4]:
                try:
                    price, prev = float(f[3]), float(f[4])
                    # 合股/分股日腾讯沿用未调整昨收（自算涨跌会虚大十倍）：官方涨跌幅字段 f[32]
                    # 与自算差超 3% 时按官方值反推有效昨收基准；正常日两者恒一致，零影响
                    pct = float(f[32]) if len(f) > 32 and f[32] else None
                    if pct is not None and prev > 0 and abs(price / prev - 1 - pct / 100) > 0.03:
                        adj = price / (1 + pct / 100)
                        if adj > 0:
                            prev = adj
                    out[sym] = {"price": price, "prev": prev}
                except (ValueError, ZeroDivisionError):
                    pass
    return {"quotes": out}


@app.get("/api/names")
async def names(syms: str = Query(...)):
    # 中文名统一入口：反手页标题（标的名）与飞书提醒标题都取这一份，避免前后端各写一张硬编码名称表
    return {"names": await _sym_names([s.strip() for s in syms.split(",") if s.strip()])}


@app.put("/api/cards")
async def cards_put(payload: dict, scope: str = "hist"):
    rows = []
    for c in payload.get("cards") or []:
        if isinstance(c, dict) and c.get("symbol"):
            rows.append((str(c["symbol"]), str(c.get("name") or ""), str(c.get("period") or "day"),
                         str(c.get("pair") or "")))
    con = _conn()
    with con:  # 一个事务内先清后插：数组顺序即 pos
        con.execute(f"DELETE FROM {_tbl(scope, 'cards')}")
        con.executemany(f"INSERT INTO {_tbl(scope, 'cards')} (pos, symbol, name, period, pair) "
                        f"VALUES (?, ?, ?, ?, ?)",
                        [(i, s, n, p, pr) for i, (s, n, p, pr) in enumerate(rows)])
    con.close()
    return {"ok": True, "count": len(rows)}


@app.delete("/api/cards/{symbol}")
async def cards_delete(symbol: str, scope: str = "hist"):
    # 卡片右上 ✕：后端直接删 cards/cards_live 表里该 symbol 这一行（hist/live 由 scope 映射）；
    # 只删自选卡本身，该标的买卖流水不受影响（持仓/抽屉与卡片是两套独立数据）；
    # 删中间行留下的 pos 空洞不影响 ORDER BY 排序，之后的全量保存或每日前置重排都会重编号
    con = _conn()
    with con:
        cur = con.execute(f"DELETE FROM {_tbl(scope, 'cards')} WHERE symbol=?", (symbol,))
    n = cur.rowcount
    con.close()
    if not n:
        raise HTTPException(404, "卡片不存在")
    return {"ok": True, "deleted": n}


# ---------- 画线：趋势线/水平线（前端渲染成一条折线 series，随缩放自动跟随）----------
DRAW_KINDS = ("trend", "h")


@app.get("/api/drawings")
async def drawings_get(symbol: str = Query(...), period: str = "day"):
    con = _conn()
    rows = con.execute("SELECT id, kind, pts FROM drawings WHERE symbol=? AND period=? ORDER BY id",
                       (symbol, period)).fetchall()
    con.close()
    items = []
    for r in rows:
        try:
            pts = json.loads(r["pts"])
        except ValueError:
            continue  # 坏数据跳过，不让一条线拖垮整张图
        items.append({"id": r["id"], "kind": r["kind"], "pts": pts})
    return {"items": items}


@app.post("/api/drawings")
async def drawings_add(payload: dict):
    symbol = str(payload.get("symbol") or "").strip()
    period = str(payload.get("period") or "day").strip()
    kind = str(payload.get("kind") or "")
    pts = payload.get("pts") or []
    if not symbol or kind not in DRAW_KINDS or not 1 <= len(pts) <= 2:
        raise HTTPException(400, "参数不合法：需 symbol、kind=trend|h、pts 1~2 个点")
    clean = []
    for p in pts:
        try:
            clean.append({"x": str(p.get("x")), "y": round(float(p.get("y")), 4)})
        except (TypeError, ValueError, AttributeError):
            raise HTTPException(400, "pts 需为 [{x: 类目, y: 价格}]")
    con = _conn()
    with con:
        cur = con.execute("INSERT INTO drawings (symbol, period, kind, pts, created) VALUES (?, ?, ?, ?, ?)",
                          (symbol, period, kind, json.dumps(clean, ensure_ascii=False),
                           datetime.datetime.now().strftime(TS_FMT)))
    con.close()
    return {"ok": True, "item": {"id": cur.lastrowid, "kind": kind, "pts": clean}}


@app.put("/api/drawings/{did}")
async def drawings_update(did: int, payload: dict):
    # 端点拖动改线：kind 可从 h 升为 trend（水平线拖一端即变斜线，两端高度可分别调）
    kind = str(payload.get("kind") or "")
    pts = payload.get("pts") or []
    if kind not in DRAW_KINDS or not 1 <= len(pts) <= 2:
        raise HTTPException(400, "参数不合法：需 kind=trend|h、pts 1~2 个点")
    clean = []
    for p in pts:
        try:
            clean.append({"x": str(p.get("x")), "y": round(float(p.get("y")), 4)})
        except (TypeError, ValueError, AttributeError):
            raise HTTPException(400, "pts 需为 [{x: 类目, y: 价格}]")
    con = _conn()
    with con:
        cur = con.execute("UPDATE drawings SET kind=?, pts=? WHERE id=?",
                          (kind, json.dumps(clean, ensure_ascii=False), did))
    con.close()
    if not cur.rowcount:
        raise HTTPException(404, "线不存在")
    return {"ok": True, "item": {"id": did, "kind": kind, "pts": clean}}


@app.delete("/api/drawings/{did}")
async def drawings_delete(did: int):
    con = _conn()
    with con:
        cur = con.execute("DELETE FROM drawings WHERE id=?", (did,))
    con.close()
    if not cur.rowcount:
        raise HTTPException(404, "线不存在")
    return {"ok": True, "deleted": cur.rowcount}


@app.delete("/api/drawings")
async def drawings_clear(symbol: str = Query(...), period: str = "day"):
    con = _conn()
    with con:
        cur = con.execute("DELETE FROM drawings WHERE symbol=? AND period=?", (symbol, period))
    con.close()
    return {"ok": True, "deleted": cur.rowcount}


@app.get("/api/prefs")
async def prefs_get():
    # 全部界面偏好一次返回 {prefs: {key: value}}；空库返回空对象，前端按默认值渲染
    con = _conn()
    rows = con.execute("SELECT key, value FROM prefs").fetchall()
    con.close()
    return {"prefs": {r["key"]: r["value"] for r in rows}}


@app.put("/api/prefs")
async def prefs_put(payload: dict):
    # 增量 upsert：只写传入的键，未传的键不动（「清除」= 写空串，同样落库防旧值复活）；
    # 键限 ascii 字母数字下划线且长度<=32、值长度<=64：只收日期/页签这类短偏好，防误存大对象
    items = []
    for k, v in (payload.get("prefs") or {}).items():
        k, v = str(k).strip(), str(v)
        if k and len(k) <= 32 and len(v) <= 64 and all(c.isascii() and (c.isalnum() or c == "_") for c in k):
            items.append((k, v))
    con = _conn()
    with con:
        con.executemany("INSERT OR REPLACE INTO prefs (key, value) VALUES (?, ?)", items)
    con.close()
    return {"ok": True, "count": len(items)}


@app.get("/api/recent")
async def recent_get(limit: int = 8):
    # 最近搜过的标的（跨浏览器共享，跟库走）：按最近一次选中时间倒序，默认给 8 条
    n = max(1, min(limit, 20))
    con = _conn()
    rows = con.execute("SELECT symbol, name FROM recent_sym ORDER BY ts DESC LIMIT ?", (n,)).fetchall()
    con.close()
    return {"items": [{"symbol": r["symbol"], "name": r["name"]} for r in rows]}


@app.post("/api/recent")
async def recent_post(payload: dict):
    # 选中一只标的就记一条（同代码覆盖时间戳置顶，不产生重复）；只留最近 40 条，防表无限增长
    sym = str(payload.get("symbol") or "").strip()
    name = str(payload.get("name") or "").strip()
    if not sym or len(sym) > 24:
        return {"ok": False}
    con = _conn()
    with con:
        con.execute("INSERT OR REPLACE INTO recent_sym (symbol, name, ts) VALUES (?, ?, ?)",
                    (sym, name[:32], datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
        con.execute("DELETE FROM recent_sym WHERE symbol NOT IN "
                    "(SELECT symbol FROM recent_sym ORDER BY ts DESC LIMIT 40)")
    con.close()
    return {"ok": True}


@app.get("/api/account")
async def account_get(scope: str = "hist", as_of: str = ""):
    # 账户本金与可用资金：可用资金 = 本金 − 累计买入金额 + 累计卖出回笼（次日到账），由 orders 流水重演推导不落库（删单自动重算）
    # as_of：历史回放视点——可用资金同样只算该时点前的流水（18号买的单在17号视点里还没扣钱）
    a = _norm_asof(as_of)
    s = "live" if scope == "live" else "hist"
    con = _conn()
    row = con.execute("SELECT capital FROM account WHERE scope=?", (s,)).fetchone()
    sql = f"SELECT id, side, price, qty, ts FROM {_tbl(scope, 'orders')}"
    args = ()
    if a:
        sql += " WHERE ts <= ?"
        args = (a,)
    rows = con.execute(sql, args).fetchall()
    splits = await _splits_for(con, scope)
    # 只有「重演时真正成交」的卖出才能回笼资金：卖超被 _replay 跳过的坏单（如 10-30 那笔已无持仓的
    # usSOXS 卖出）曾在现金里凭空多出一笔钱（50.34×200=10068），而持仓根本没减，导致总资产虚增
    _, realized, _ = _replay(con, scope=scope, as_of=a, splits=splits)
    con.close()
    capital = row["capital"] if row else 0.0
    # 卖出回笼资金次日到账（与持仓「卖出次日生效」同口径）：视点日卖出的钱不计入，
    # 否则当天份额还在市值里、卖出款又已进现金，总资产会凭空多出一笔
    today = (a or datetime.datetime.now().strftime(TS_FMT))[:10]
    cash = capital - sum(r["price"] * r["qty"] for r in rows if r["side"] == "buy") \
        + sum(r["price"] * r["qty"] for r in rows
              if r["side"] == "sell" and r["ts"][:10] < today and r["id"] in realized)
    return {"capital": capital, "cash": round(cash, 2)}


@app.put("/api/account")
async def account_put(payload: dict, scope: str = "hist"):
    # 改本金：只写本金值，历史流水不动（可用资金随本金即时变化）
    try:
        capital = float(payload.get("capital"))
    except (TypeError, ValueError):
        raise HTTPException(400, "capital 必须是数字")
    if not capital > 0:
        raise HTTPException(400, "capital 必须大于 0")
    s = "live" if scope == "live" else "hist"
    con = _conn()
    with con:
        con.execute("INSERT OR REPLACE INTO account (scope, capital) VALUES (?, ?)", (s, capital))
    con.close()
    return {"ok": True, "capital": capital}


# ---------- 收盘前 10 分钟「买入信号」桌面提醒 ----------
# 扫两张自选卡表（cards + cards_live）的并集，命中就弹 Windows 右下角通知。判定与回测同一套口径
# （docs/回测规则口径.md）：MA3 在 MA5 上方（金叉后、死叉前的买入区间）当日就该买；
# 盘中拿不到“今日收盘价”的终值，一律用实时报价现价近似；历史只取到
# 昨日为止，不依赖上游是否已出当日 K 线（腾讯日K盘中给不给当日根都能算）。
REMIND_BEFORE = 10  # 分钟：收盘前多久开扫（同时当作窗口长度，服务中途启动也不会漏）
REMIND_CLOSE = {"a": (15, 0), "hk": (16, 0), "us": (16, 0)}  # 各市场收市时刻（当地时区）
MKT_CN = {"a": "A股", "hk": "港股", "us": "美股"}
_REMIND_DONE = {}  # 市场 -> 已提醒的当地日期：同一收盘窗口只弹一次
_REMIND_BEAT = {"n": 0, "at": ""}  # 后台循环心跳：/api/notify/scan 回显，用于确认定时任务真的在跑
TOAST_PS1 = Path(__file__).resolve().parent / "toast.ps1"


def _beijing_now():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) + datetime.timedelta(hours=8)


def _nth_sunday(y, m, n):
    d0 = datetime.date(y, m, 1)
    return d0 + datetime.timedelta(days=(6 - d0.weekday()) % 7 + 7 * (n - 1))


def _mkt_now(mkt):
    # 该市场当地的当前时间：A股/港股与北京同区；美股按美东时令（夏令时 UTC-4 = 北京-12，冬令时北京-13）
    bj = _beijing_now()
    if mkt != "us":
        return bj
    dst = _nth_sunday(bj.year, 3, 2) <= bj.date() < _nth_sunday(bj.year, 11, 1)  # 3月第二个周日~11月第一个周日
    return bj - datetime.timedelta(hours=12 if dst else 13)


def _mkt_of(sym):
    if sym.startswith(("sh", "sz")):
        return "a"
    if sym.startswith("hk"):
        return "hk"
    if sym.startswith("us"):
        return "us"
    return ""


def _ts_day(s):
    # 腾讯报价时间戳三种写法：A股 20261027161455 / 美股 2026-10-27 16:00:01 / 港股 2026/10/27 16:08:28
    return "".join(c for c in (s or "") if c.isdigit())[:8]


async def _qt_bulk(syms):
    # 批量取现价/今开/时间戳：qt.gtimg.cn 逗号分隔一次拉完，请求数不随卡片数增长
    out = {}
    for i in range(0, len(syms), 40):
        try:
            txt = await get_text(QT + ",".join(syms[i:i + 40]), gbk=True)
        except Exception:
            continue
        for line in txt.split(";"):
            if "=" not in line or '"' not in line:
                continue
            var, _, rest = line.partition("=")
            f = rest.split('"')[1].split("~")
            if len(f) <= 30 or not f[3]:
                continue
            try:
                out[var.strip().removeprefix("v_")] = {
                    "price": float(f[3]),
                    "prev": float(f[4]) if f[4] not in ("", "0") else 0.0,  # 昨收：顶部条算涨幅用
                    "open": float(f[5]) if f[5] not in ("", "0") else 0.0,
                    "day": _ts_day(f[30]),
                }
            except ValueError:
                pass
    return out


async def _signal_of(sym, mkt, q, sem):
    # 单票判定：今日无报价（休市/停牌/上游未更新）直接跳过，不拿昨收冒充今日价
    today = _mkt_now(mkt).date().strftime("%Y%m%d")
    if not q or q["price"] <= 0 or q["day"] != today:
        return None
    async with sem:
        d = await kline(sym, "day", 12, "", "")
    rows = d.get("klines") or []
    hist = [r for r in rows if r[0][:10].replace("-", "") < today]  # 只保留昨日及更早
    if len(hist) < 5:
        return None  # MA3/MA5 最远用到前五根收盘，不够就不判
    px = q["price"]
    c1, c2, c3, c4, c5 = (float(hist[-k][2]) for k in (1, 2, 3, 4, 5))  # 昨收、前二至前五根收盘
    ma3 = (c2 + c1 + px) / 3  # 今日 MA3 = 前两日收盘 + 今日现价
    ma5 = (c4 + c3 + c2 + c1 + px) / 5  # 今日 MA5（同口径用现价代今日收盘）
    if not ma3 > ma5:
        return None  # 3 日线不在 5 日线上方（未金叉或已死叉）：不在买入区间，不提醒
    return {"symbol": sym, "price": px, "ma3": round(ma3, 4), "ma5": round(ma5, 4)}


async def _heat_of(sym, mkt, q, sem):
    # 顶部固定条「优异标的」用：与 _signal_of 完全同一套数据与口径，但每只都返回（含没命中的），
    # 由前端自己排序展示。hit=True 即收盘前提醒会弹出来的那一只。
    today = _mkt_now(mkt).date().strftime("%Y%m%d")
    async with sem:
        d = await kline(sym, "day", 12, "", "")
    rows = d.get("klines") or []
    hist = [r for r in rows if r[0][:10].replace("-", "") < today]
    if len(hist) < 5:
        return None
    live = bool(q and q["price"] > 0 and q["day"] == today)
    px = q["price"] if live else float(hist[-1][2])  # 休市（美股白天等）用最后一根收盘当现价
    prev = (q["prev"] if live else 0) or float(hist[-2][2])
    c1, c2, c3, c4, c5 = (float(hist[-k][2]) for k in (1, 2, 3, 4, 5))
    ma3 = (c2 + c1 + px) / 3
    ma5 = (c4 + c3 + c2 + c1 + px) / 5
    ma3p, ma5p = (c3 + c2 + c1) / 3, (c5 + c4 + c3 + c2 + c1) / 5
    gc = ma3 > ma5 and ma3p <= ma5p
    hit = bool(ma3 > ma5)  # 提醒口径：金叉后每根都买，MA3 在 MA5 上方即命中
    return {"symbol": sym, "price": px, "pct": round((px / prev - 1) * 100, 2) if prev > 0 else 0.0,
            "ma3": round(ma3, 4), "ma5": round(ma5, 4), "gc": bool(gc), "hit": hit,
            # bull=MA3 在 MA5 上方且仍在上行（多头没坏）；休市标的 pct 是最后一根对前一根的涨跌
            "bull": bool(ma3 > ma5 and ma3 > ma3p), "live": live}


@app.get("/api/heat")
async def heat(force: bool = False):
    # 顶部固定条专用：一次扫完两个仓的全部标的，只返回数据、不弹通知（通知通道见 /api/notify/scan）
    # 结果缓存 3 分钟：全量扫描要拉几十次日K（并发卡在 3），上游被 WAF 拦住走降级链时能扫好几分钟；
    # 不缓存时页面每分钟重扫一次，扫描会一层层叠着跑，把浏览器同域名 6 个连接和后端连接池全占满，
    # 卡片取数排到后面，看上去就像整页反复重载
    now = time.time()
    if not force and _HEAT["d"] and now - _HEAT["t"] < HEAT_TTL:
        return _HEAT["d"]
    async with _HEAT_LOCK:  # 并发的重扫合并：后到的等前一次扫完直接拿结果，不叠加第二次全量扫
        if not force and _HEAT["d"] and time.time() - _HEAT["t"] < HEAT_TTL:
            return _HEAT["d"]
        con = _conn()
        rows = con.execute("SELECT symbol, name FROM cards UNION SELECT symbol, name FROM cards_live").fetchall()
        con.close()
        names = {r["symbol"]: r["name"] for r in rows}
        syms = list(names)
        at = _beijing_now().strftime("%H:%M:%S")
        if not syms:
            return {"items": [], "at": at}
        qs = await _qt_bulk(syms)
        sem = asyncio.Semaphore(3)
        # 卡 45 秒：上游被 WAF 拦住时每只票都要走完降级链（东财 curl 单次就到 10 秒），40 只叠起来能拖两分钟，
        # 超时就把已扫完的先上屏（信号条是展示层，缺几只无所谓，下一轮再补齐），不把整个页面拖死
        tasks = [asyncio.create_task(_heat_of(s, _mkt_of(s), qs.get(s), sem)) for s in syms]
        done, pending = await asyncio.wait(tasks, timeout=45)
        for t in pending:
            t.cancel()
        items = []
        for s, t in zip(syms, tasks):
            r = t.result() if t in done and not t.cancelled() and t.exception() is None else None
            if isinstance(r, dict):
                r["name"] = names.get(s, "")
                r["market"] = _mkt_of(s)
                items.append(r)
        out = {"items": items, "at": at}
        _HEAT.update(t=time.time(), d=out)
        return out


async def scan_signals(mkts=None):
    # 扫一遍自选卡，返回 {市场: [命中] }。mkts=None / 空集合 表示全市场
    want = set(REMIND_CLOSE) if not mkts else set(mkts) & set(REMIND_CLOSE)
    con = _conn()
    rows = con.execute("SELECT symbol, name FROM cards UNION SELECT symbol, name FROM cards_live").fetchall()
    con.close()
    names = {r["symbol"]: r["name"] for r in rows}
    syms = [s for s in names if _mkt_of(s) in want]
    if not syms:
        return {}
    qs = await _qt_bulk(syms)
    sem = asyncio.Semaphore(3)  # 限并发：37 卡同时打上游会触发腾讯 WAF
    res = await asyncio.gather(*(_signal_of(s, _mkt_of(s), qs.get(s), sem) for s in syms),
                               return_exceptions=True)
    out = {}
    for s, r in zip(syms, res):
        if isinstance(r, dict):
            r["name"] = names.get(s, "")
            r["market"] = _mkt_of(s)
            out.setdefault(_mkt_of(s), []).append(r)
    return out


def _push_src():
    # 来源标记：云端与本机各跑一份后端、共用同一个推送通道，消息末尾要能一眼分清是谁发的。
    # 按平台判（Windows/macOS = 本机看盘，其余 = 云端部署）：darwin 也算本地，
    # 否则在 Mac 上跑本机服务会把自己标成「云服务器」，两个来源就分不开了；部署侧可用环境变量 FUND_PUSH_SRC 覆盖
    v = (os.environ.get("FUND_PUSH_SRC") or "").strip()
    if v:
        return v
    return "来自本地服务器" if sys.platform in ("win32", "darwin") else "来自云服务器"


def _toast(title, body):
    # 零依赖桌面通知：调 toast.ps1（纯 ASCII，中文走命令行参数）；服务器无桌面，直接跳过
    if sys.platform != "win32":
        return
    try:
        subprocess.Popen(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass",
                          "-File", str(TOAST_PS1), "-Title", title, "-Body", body],
                         **_NO_WINDOW)  # CREATE_NO_WINDOW：不闪黑框
    except Exception:
        pass


def push_hits(hits, force=False):
    # 命中列表 → 一条通知（最多列 4 只，其余并成“等 N 只”）。force=手动测试时无命中也给回执
    flat = [h for v in hits.values() for h in v]
    if not flat:
        if force:
            _toast("买入信号 · 无命中", "当前没有自选票处在 MA3 上穿 MA5 后的买入区间\n" + _push_src())
        return 0
    lines = [f"{h['name'] or h['symbol']} {h['price']:.2f}" for h in flat[:4]]
    if len(flat) > 4:
        lines.append(f"等共 {len(flat)} 只")
    lines.append(_push_src())
    _toast(f"买入信号 · {len(flat)} 只", "\n".join(lines))
    return len(flat)


def _remind_due(mkt):
    lt = _mkt_now(mkt)
    if lt.weekday() >= 5:
        return False  # 周末直接跳过（节假日靠“今日无报价”判定）
    ch, cm = REMIND_CLOSE[mkt]
    t0 = ch * 60 + cm - REMIND_BEFORE
    cur = lt.hour * 60 + lt.minute
    return t0 <= cur < t0 + REMIND_BEFORE and _REMIND_DONE.get(mkt) != lt.date().isoformat()


async def _remind_loop():
    # 每 20 秒醒一次：落在某市场的收盘前窗口里就扫该市场并弹通知，弹过当天不再弹
    while True:
        try:
            for mkt in list(REMIND_CLOSE):
                if not _remind_due(mkt):
                    continue
                hits = await scan_signals({mkt})
                _REMIND_DONE[mkt] = _mkt_now(mkt).date().isoformat()
                push_hits(hits)
        except Exception:
            pass  # 提醒属旁路功能，任何异常都不能影响行情主链路
        _REMIND_BEAT["n"] += 1
        _REMIND_BEAT["at"] = _beijing_now().strftime(TS_FMT)
        await asyncio.sleep(20)


@app.on_event("startup")
async def _start_remind_loop():
    asyncio.create_task(_remind_loop())


@app.get("/api/notify/scan")
async def notify_scan(market: str = "all"):
    # 手动测试：立刻跑一遍扫描并弹通知（无命中也会弹一条回执，用于验证通知通道）
    hits = await scan_signals(None if market in ("", "all") else {market})
    n = push_hits(hits, force=True)
    flat = [h for v in hits.values() for h in v]
    return {"count": n, "hits": flat, "heartbeat": dict(_REMIND_BEAT),
            "scanned": list(REMIND_CLOSE if market in ("", "all") else {market} & set(REMIND_CLOSE))}


# ---------- 微信推送买卖点（「全额&趋势安全」判据 · 分钟档）----------
# 口径：与反手页 fanshou.html 的按钮逐字一致——同 tf=sr5、同周期、同 full 开关、同本金，直接调 bt_run_pair
# （full=true 即「全额&趋势安全」：一次把可用资金全额买入、卖出一次性全平）。不另写第二套判据，避免规则漂移。
# 推送通道五选一（配在 server/push.json，改完无需重启，每轮重读）：
#   serverchan = 微信「服务通知」（扫码拿 SendKey）  pushplus = 公众号模板消息（拿 token）
#   wxpusher   = 关注公众号后按 uid 推            wecom    = 企业微信群机器人 webhook
#   feishu     = 飞书群自定义机器人 webhook（免费；机器人开了签名校验才填 feishu_secret）
# 去重：cards.db 的 push_sent 表按「A|B|K线时间|方向|腿」记一行，重启/重扫都不会重复推；
# 每对标的首次扫描只记基线不推送，避免把窗口内历史成交一次性刷屏。
PUSH_CFG_PATH = Path(__file__).resolve().parent / "push.json"
# 反手提醒的默认文案（用户口径：首行方括号给「组名 策略 周期」，下面每条腿一行、前缀「·」，
# 内容写成「中文名+代码+买卖时点」）。
# push.json 含各通道 webhook 密钥、不入库，所以模板正文放在代码里当兜底：新机器 clone、云端新部署
# 都能直接按正确口径发。弹窗里一旦写过就落进 push.json 的 last_msg 并优先于它（写空串＝仍按默认信号各发一条）。
DEFAULT_LAST_MSG = ("【{{显示名}} {{策略项目}} {{K线周期}}】\n"
                    "·{{标的1的中英文名+买/卖时点}}\n"
                    "·{{标的2的中英文名+买/卖时点}}")
# 老版本内建的默认模板（两条腿挤在一行）：push.json 里已经落过这份字符串的老机器，
# 读配置时就地换成上面的新版，不用手工改文件；用户自己写过的文案一律不动。
_OLD_DEFAULT_LAST_MSG = ("{{显示名}} {{策略项目}} {{K线周期}} "
                         "{{标的1的中英文名+买/卖时点}}{{标的2的中英文名+买/卖时点}}")
# src：美股分钟K的取数源，必须与反手页「数据源」同源（空/sina=新浪，em=东财）。
# 不同源时冷门美股（usDULL 这类一天只成交几根的）推送信号会和页面差一两根，
# 用户看到的就是「飞书的买卖点跟实际不一样」。
PUSH_DEFAULT = {"channel": "", "serverchan": "", "pushplus": "", "wxpusher_app": "",
                "wxpusher_uid": "", "wecom": "", "feishu": "", "feishu_secret": "",
                "p": "m60", "full": True, "mode": "full",
                "capital": 100000.0, "pairs": [["usSOXS", "usSOXL"]], "poll": 30,
                "toast": True, "days": 3, "src": "", "last_msg": DEFAULT_LAST_MSG,
                # 本地/云端规则联动：cloud_url 配了就直接 HTTP 推（云端有公网入口时）；
                # 没配则走 _deploy/deploy.json 的 SSH（云端 8000 目前无公网映射）；
                # sync_out=False 可单独关掉本机外推；sync_token 两端写成同一个才允许云端接收
                "cloud_url": "", "sync_token": "", "sync_out": None}
# 提醒档位（与反手页三个策略按钮一一对应）：full=全额&趋势安全 / batch=分批&止损反手&安全 / half=半额&止损反手&风险
# 这份只是内置默认：真实档位表以 cards.db 的 strategies 表为准，_push_modes_load() 会把表里的 id→名称同步进来
PUSH_MODES = {"full": "全额&趋势安全", "batch": "分批&止损反手&安全", "half": "半额&止损反手&风险"}
PUSH_PNAME = {"m1": "1分", "m5": "5分", "m15": "15分", "m30": "30分", "m60": "60分", "day": "日"}


def _push_modes_load():
    # 档位 id→名称一律以 strategies 表为准（三档策略规则的唯一事实源），表缺失时保留上头那份内置默认，
    # 保证建表失败也不会让推送/提醒整体不可用。原地更新，所有引用 PUSH_MODES 的地方自动跟上
    try:
        rows = _strategy_list()
    except Exception:
        return PUSH_MODES
    names = {str(r["id"]): str(r["name"]) for r in rows if int(r.get("on_") or 0)}
    if names:
        PUSH_MODES.clear()
        PUSH_MODES.update(names)
    return PUSH_MODES


def _strategy_view(rows):
    # 下发给前端（反手页三个按钮 + 提醒弹窗的「策略项目」）的规则视图：
    # 判据数字与开关都在这里，前端不再自己写第二份判据文案，避免与引擎漂移
    return [{k: r.get(k) for k in STRATEGY_COLS} | {"id": str(r.get("id") or ""),
                                                    "updated": r.get("updated") or ""}
            for r in rows]


_push_modes_load()


def _push_sym(raw):
    # 弹窗传来的代码规范化成项目惯例：前缀小写 + 代码体大写（usSOXL / hk00700 / sh515880）
    v = str(raw or "").strip().replace(" ", "")
    low, pre, body = v.lower(), "", v
    for p in ("us", "hk", "sh", "sz"):
        if low.startswith(p) and len(low) > 2:
            pre, body = p, v[2:]
            break
    if not pre:
        pre = "us"
    body = body.upper()
    if pre == "hk" and body.isdigit():
        body = body.zfill(5)
    return f"{pre}{body}" if body else ""


def _push_day_param(v):
    # 时间范围参数的规范化：只认 YYYY-MM-DD（页面 input[type=date] 的格式），空值=不限
    s = str(v or "").strip().replace("/", "-")
    if not s:
        return ""
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", s):
        raise HTTPException(400, "日期只支持 YYYY-MM-DD（或留空=不限）")
    return s


_PUSH_BEAT = {"n": 0, "at": "", "last": None}  # 心跳：/api/push/scan 回显，用于确认后台循环在跑


def _push_mode(cfg):
    # 档位归一：新配置读 mode，老配置只有 full 布尔时按它推导
    mode = str(cfg.get("mode") or "").strip().lower()
    return mode if mode in PUSH_MODES else ("full" if cfg.get("full") else "batch")


def _push_rules_legacy(cfg):
    # 老口径的 rules 合成（只给一次性迁移用）：新结构 rules=[{id,mode,p,pairs,on,at,capital}]；
    # 老配置只有顶层 mode/p/pairs 时合成一条，保证升级后原来的提醒不丢
    out = []
    for i, r in enumerate(cfg.get("rules") or []):
        if not isinstance(r, dict):
            continue
        pairs = []
        for pr in r.get("pairs") or []:
            if isinstance(pr, (list, tuple)) and len(pr) >= 2 and pr[0] and pr[1]:
                pairs.append([str(pr[0]), str(pr[1])])
        if not pairs:
            continue
        mode = str(r.get("mode") or "").strip().lower()
        out.append({"id": str(r.get("id") or f"r{i + 1}"),
                    "mode": mode if mode in PUSH_MODES else "full",
                    "p": r.get("p") if r.get("p") in SR_LIMITS else "m60",
                    "pairs": pairs, "on": bool(r.get("on", True)),
                    "at": str(r.get("at") or ""),
                    "capital": float(r.get("capital") or cfg.get("capital") or 100000.0)})
    if not out and cfg.get("pairs"):
        out.append({"id": "default", "mode": cfg["mode"], "p": cfg["p"],
                    "pairs": cfg["pairs"], "on": True, "at": "",
                    "capital": float(cfg["capital"])})
    return out


def _push_rule_src(rule, fallback=""):
    # 规则级数据源：这条提醒自己钉住的源优先（如「3倍黄金」钉东财，买卖两个方向都走它），
    # 没钉（src 为空）就跟随全局——push.json 的 src，即反手页顶上那个数据源下拉
    s = str((rule or {}).get("src") or "").strip().lower()
    return s if s in ("sina", "em") else str(fallback or "").strip().lower()


def _push_src_name(s):
    # 数据源中文名：空=跟随全局
    return {"em": "东财", "sina": "新浪"}.get(str(s or "").strip().lower(), "")


def _push_rules_view(rules):
    # 给前端的展示态：档位/周期都翻成中文名，标的对拆成 a/b 两个字段，label 是推送里用的短名；
    # src 是这条提醒自己的数据源（空=跟随全局），src_name 直接给弹窗显示
    return [{"id": r["id"], "mode": r["mode"], "mode_name": PUSH_MODES.get(r["mode"], r["mode"]),
             "p": r["p"], "p_name": PUSH_PNAME.get(r["p"], r["p"]),
             "pair_a": r["pairs"][0][0], "pair_b": r["pairs"][0][1],
             "label": r.get("label") or "",
             "src": str(r.get("src") or ""), "src_name": _push_src_name(r.get("src")) or "跟全局",
             "start": r.get("start") or "", "end": r.get("end") or "",
             "on": bool(r["on"]), "at": r["at"]} for r in rules]


# cards.db 里的提醒策略表：一条提醒 = 档位 + K线周期 + 上下标的对，是推送的唯一事实源；
# 此前存在 push.json 的 rules 数组里的老数据在首次启动时一次性搬进表，之后 push.json 只留通道密钥等配置
PUSH_RULES_DDL = ("CREATE TABLE IF NOT EXISTS push_rules ("
                  "id INTEGER PRIMARY KEY AUTOINCREMENT, mode TEXT NOT NULL, p TEXT NOT NULL, "
                  "pair_a TEXT NOT NULL, pair_b TEXT NOT NULL, on_ INTEGER NOT NULL DEFAULT 1, "
                  "capital REAL NOT NULL DEFAULT 100000.0, label TEXT NOT NULL DEFAULT '', "
                  "start_day TEXT NOT NULL DEFAULT '', end_day TEXT NOT NULL DEFAULT '', "
                  "src TEXT NOT NULL DEFAULT '', "
                  "created TEXT NOT NULL, updated TEXT NOT NULL)")
_PUSH_RULES_READY = False


def _push_rules_ensure():
    # 建表 + 一次性迁移：表空时才从 push.json 搬（搬完立刻清掉旧 rules/顶层 pairs，杜绝删光后“幽灵复活”）
    global _PUSH_RULES_READY
    if _PUSH_RULES_READY:
        return
    con = _conn()
    try:
        with con:
            con.execute(PUSH_RULES_DDL)
        # label 是后加的列（推送里用来区分“3倍半导体 / 2倍三星”这类标的组），旧库就地补列；
        # start_day/end_day 同样是后加的：提醒的时间范围（与页面同一个 start/end 口径），空=不限；
        # src 也是后加的：这条提醒自己的取数源（空=跟随 push.json 的 src，即页面那个数据源下拉）
        cols = {r["name"] for r in con.execute("PRAGMA table_info(push_rules)").fetchall()}
        for col in ("label", "start_day", "end_day", "src"):
            if col not in cols:
                with con:
                    con.execute(f"ALTER TABLE push_rules ADD COLUMN {col} TEXT NOT NULL DEFAULT ''")
        n = con.execute("SELECT COUNT(1) AS c FROM push_rules").fetchone()["c"]
        if not n:
            raw = _push_load_raw()
            cfg = dict(PUSH_DEFAULT)
            cfg.update(raw if isinstance(raw, dict) else {})
            pairs = []
            for pr in cfg.get("pairs") or []:
                if isinstance(pr, (list, tuple)) and len(pr) >= 2 and pr[0] and pr[1]:
                    pairs.append([str(pr[0]), str(pr[1])])
            cfg["pairs"] = pairs
            cfg["p"] = cfg["p"] if cfg.get("p") in SR_LIMITS else "m60"
            cfg["mode"] = _push_mode(cfg)
            legacy = _push_rules_legacy(cfg)
            now = _beijing_now().strftime(TS_FMT)
            with con:
                for r in legacy:
                    pr = r["pairs"][0]
                    con.execute("INSERT INTO push_rules(mode, p, pair_a, pair_b, on_, capital, created, updated) "
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                                (r["mode"], r["p"], pr[0], pr[1], 1 if r["on"] else 0,
                                 float(r["capital"]), r["at"] or now, r["at"] or now))
            if legacy and isinstance(raw, dict):
                drop = [k for k in ("rules", "pairs", "mode", "p", "full") if k in raw]
                if drop:
                    for k in drop:
                        raw.pop(k, None)
                    PUSH_CFG_PATH.write_text(json.dumps(raw, ensure_ascii=False, indent=2), encoding="utf-8")
    finally:
        con.close()
    _PUSH_RULES_READY = True


def _push_db_rules():
    # 表 → 内存结构（键名与 §_push_rules_legacy 一致，推送与前端展示都直接用它）
    _push_rules_ensure()
    con = _conn()
    try:
        rows = con.execute("SELECT * FROM push_rules ORDER BY id").fetchall()
    finally:
        con.close()
    return [{"id": str(r["id"]),
             "mode": r["mode"] if r["mode"] in PUSH_MODES else "full",
             "p": r["p"] if r["p"] in SR_LIMITS else "m60",
             "pairs": [[r["pair_a"], r["pair_b"]]],
             "label": (r["label"] or "") if "label" in r.keys() else "",
             "start": (r["start_day"] or "") if "start_day" in r.keys() else "",
             "end": (r["end_day"] or "") if "end_day" in r.keys() else "",
             "src": (r["src"] or "").lower() if "src" in r.keys() else "",
             "on": bool(r["on_"]), "at": r["updated"],
             "capital": float(r["capital"] or 100000.0)} for r in rows]


# ---------- 策略买卖点快照表（push_points）----------
# push_rules 只存「当前这套条件」；这张表把每个标的组在每套条件下算出的买卖时点逐条落库，
# 每行都带着算出它时的条件（档位/周期/上下标的/时间范围/数据源，合成 cond 签名）。
# 用户改条件后旧点原样留在库里（cond 不同），新点按新条件另起——改策略前后的买卖点能并存对照，
# 而不是像 push_sent 那样只记得住「推过没推过」。
_PUSH_POINTS_READY = False


def _push_points_ensure(con=None):
    # 建表：给了连接就跟着调用方的事务走，没给就自己开一个（与 push_rules 一样首次访问即建，不用迁移脚本）
    global _PUSH_POINTS_READY
    if con is not None:
        if not _PUSH_POINTS_READY:
            con.execute(PUSH_POINTS_DDL)
            _PUSH_POINTS_READY = True
        return
    if _PUSH_POINTS_READY:
        return
    c = _conn()
    try:
        with c:
            c.execute(PUSH_POINTS_DDL)
    finally:
        c.close()
    _PUSH_POINTS_READY = True


def _push_cond(rule, src):
    # 条件签名：同一签名＝同一套设置算出的同一份买卖点集合；任一项变了就另起一份，互不覆盖
    a, b = (rule.get("pairs") or [["", ""]])[0]
    return "|".join([str(rule.get("mode") or ""), str(rule.get("p") or ""), str(a), str(b),
                     str(rule.get("start") or ""), str(rule.get("end") or ""), str(src or "")])


def _push_win_of(rule, now_dt, hours=0):
    # 弹窗右列的窗口口径：hours>0 是滚动的近 N 小时；hours<=0（默认）就是这条提醒自己的
    # 「时间范围」start_day ~ end_day（end 空=最新）——与回测/扫描跑的是同一段区间，
    # 两边算出的买卖点才对得上。start/end 是当地日历日，按当日 00:00 与次日 00:00 取整
    if float(hours or 0) > 0:
        return now_dt - datetime.timedelta(hours=float(hours)), now_dt

    def _d(v):
        v = str(v or "").strip()[:10]
        if not v:
            return None
        try:
            return datetime.datetime.strptime(v, "%Y-%m-%d")
        except ValueError:
            return None

    since, end = _d(rule.get("start")), _d(rule.get("end"))
    until = (end + datetime.timedelta(days=1)) if end else now_dt
    return since, until


def _push_in_win(at, since, until):
    # 点是否落在窗口内：解析不了的时刻一律留下（宁多勿少，前端会照实显示）
    dt = _push_dt(at)
    if dt is None:
        return True
    return (since is None or dt >= since) and (until is None or dt <= until)


def _push_cond_name(rule, src):
    # 条件签名的人话版本：弹窗里靠它说清「这个点是在哪套设置下算出来的」
    a, b = (rule.get("pairs") or [["", ""]])[0]
    win = f"{rule.get('start') or '不限'}~{rule.get('end') or '最新'}"
    s = str(src or "")
    return (f"{PUSH_MODES.get(str(rule.get('mode') or ''), rule.get('mode') or '')} · "
            f"{PUSH_PNAME.get(str(rule.get('p') or ''), rule.get('p') or '')} · {a}/{b} · {win} · "
            f"{'东财' if s == 'em' else ('新浪' if s == 'sina' else '默认源')}")


# 弹窗右列两张小 K 线：按这条提醒自己的周期取数（与推送同一个源、同一档），
# 48 小时窗口在不同周期下根数差几十倍，所以先按档位卡取数上限，再由 _push_kline_window 裁到窗口
_PUSH_KLINE_LIMIT = {"m1": 676, "m5": 660, "m15": 676, "m30": 676, "m60": 676, "day": 300}


def _push_kline_window(rows, ind, since_dt, p, until_dt=None):
    # 只留 [since, until] 区间内的 K 线（再往前带 2 根做上下文，窗口边界不会从半根开始）
    # 均线是后端在全量取数上算好再切片的，这里必须用同一段下标切，否则线与 K 线会错位
    rows = rows or []
    if not rows or (since_dt is None and until_dt is None):
        return rows, ind or {}
    if p == "day":   # 日档类目只有日期（2026-11-30），按 8 位日号比
        fmt, n = "%Y%m%d", 8
    else:
        fmt, n = "%Y%m%d%H%M", 12
    s = since_dt.strftime(fmt) if since_dt else ""
    u = until_dt.strftime(fmt) if until_dt else "999999999999"
    kidx = lambda r: "".join(c for c in str(r[0]) if c.isdigit())[:n]
    hit = [i for i, r in enumerate(rows) if s <= kidx(r) <= u]
    if not hit:   # 窗口内一根都没有（长假/上游缺根）：退回最近 40 根，图上有东西看比全空强
        lo, hi = max(0, len(rows) - 40), len(rows)
    else:
        lo, hi = max(0, hit[0] - 2), hit[-1] + 1
    keep = {k: (v[lo:hi] if isinstance(v, list) and len(v) == len(rows) else v)
            for k, v in (ind or {}).items()}
    return rows[lo:hi], keep


# ---------- 规则信号：把「规则库这一档」的条件逐根对照 K 线 ----------
# 与 bt_run_pair / bt_run_pair_half 读同一批表字段（ma_fast/ma_slow/ma_mid/ma3 + buy_*/sell_*），
# 逐根回放一个「名义账户」（窗口起点空仓满现金）：条件成立的根标买卖，并按表里的
# buy_pct/sell_pct 算出这一下该买/该卖多少份额与金额（只算量，不改变判据本身）。
# 专门回答「提醒弹窗这 48 小时里哪几根该动手、各动多少」——弹窗右列的小图与点表就用它。
# engine=pair_half（半额风险档）在引擎里本来就不看 MA5/MA85，这里同样不加那条门禁。
def _push_k_signals(strat, rows, ind, sym="", capital=100000.0, since=None, until=None):
    # 表里没有这一档（被删/改名）时返回空：宁可不显示，也不拿硬编码常量冒充“规则库”
    if not strat or not rows:
        return []
    ind = ind or {}

    def _ma(key, dflt):
        # 均线根数也由表决定：ind 里有同根数的那条就直接用（kline 已按 MA_WARM 预热算好），
        # 表里改成别的根数时现算一份，保证「表说什么就判什么」
        n = int(_strat_num(strat, key, dflt))
        arr = ind.get(f"ma{n}")
        if not (isinstance(arr, list) and len(arr) == len(rows)):
            arr = sr_ma(rows, n)
        return n, arr

    nf, fast = _ma("ma_fast", SR_MA_FAST)
    ns, slow = _ma("ma_slow", SR_MA_SLOW)
    nm, mid = _ma("ma_mid", SR_MA_MID)
    n3, m3 = _ma("ma3", SR_BEAR_MA)
    w_body = _strat_on(strat, "buy_body_gt_slow", False)
    w_fast = _strat_on(strat, "buy_close_gt_fast", False)
    w_mid = _strat_on(strat, "buy_close_gt_mid", False)
    w_boxup = _strat_on(strat, "buy_box_up", False)
    w_m3up = _strat_on(strat, "buy_ma3_up", False)
    w_topup = _strat_on(strat, "buy_top_up", False)
    s_mid = _strat_on(strat, "sell_below_mid", False)
    s_slow = _strat_on(strat, "sell_below_slow", False)
    s_boxdn = _strat_on(strat, "sell_box_dn", False)
    # s_bear（阴线破 1/5）单独在下面叠“只对全额口径生效”的条件，这里不再直接用表开关
    s_topdn = _strat_on(strat, "sell_top_dn", False)
    # 快线上穿慢线是 pair 引擎内置门禁（表里没有独立开关）：只在非半额档参与买入判定，
    # slow 缺值（港股高档位预热不足）时按“没有这条线”忽略，与引擎口径一致
    crossing = str(strat.get("engine") or "") != "pair_half"
    # 阴线破 1/5 这条在引擎里只对「全额」资金口径生效（batch 档即使表里开着也不会触发），这里同口径
    bear_on = _strat_on(strat, "sell_bear_box", False) and str(strat.get("capital_mode") or "") == "all_in"
    # ---- 份额口径（全部读表，与引擎同源）：buy_pct/sell_pct/capital_mode/each/cost ----
    # 每条腿各开一个名义账户：窗口起点按「空仓 + 满现金」推演，买入用该腿额度×buy_pct，
    # 卖出用当前持仓×sell_pct。这样每个点的份额就是“若真按规则做，这一下该下多少股多少钱”。
    _buy_pct = float(_strat_num(strat, "buy_pct", 100)) / 100.0
    _sell_pct = float(_strat_num(strat, "sell_pct", 100)) / 100.0
    _each = float(_strat_num(strat, "each", SR_EACH))
    _cost = float(_strat_num(strat, "cost", SR_COST))
    _cmode = str(strat.get("capital_mode") or "")
    leg_cap = float(capital or 100000.0)
    if _cmode == "half_split":
        leg_cap /= 2.0          # 半额档：本金对半，每条腿只拿自己那份
    cash, qty = leg_cap, 0.0    # 该腿名义账户：现金 / 持仓份额
    out = []
    for i in range(1, len(rows)):   # 首根没有前一根可比，既不判买也不判卖（与引擎同一条边界）
        r, prv = rows[i], rows[i - 1]
        at = bt_lab(r[0])
        # 窗口外的根不累计也不输出：名义账户从「窗口首根 = 空仓 + 满现金」起算，
        # 不然窗口前几百根的买卖会把现金/持仓推到窗口内看不出意义的状态
        if not _push_in_win(at, since, until):
            continue
        close, opn = float(r[2]), float(r[1])
        top, bot, _ = bt_box(r)
        ptop, pbot, _ = bt_box(prv)
        f = fast[i] if i < len(fast) else None
        s = slow[i] if i < len(slow) else None
        m = mid[i] if i < len(mid) else None
        a3 = m3[i] if i < len(m3) else None
        p3 = m3[i - 1] if i - 1 < len(m3) else None
        # 半额风险档在引擎里整根要求 MA3 与前一根 MA3 都有值（缺值那根不买不卖），
        # 这里保持同一门禁，否则预热不足的头几根会多标出引擎根本不会成交的买点
        if not crossing and (a3 is None or p3 is None):
            continue
        # ---- 买入：开着的门禁必须全部成立 ----
        gates = []
        if crossing and f is not None and s is not None:
            gates.append((f > s * (1 + SR_MA_BUF), f"MA{nf}>MA{ns}"))
        if w_fast and f is not None:
            gates.append((close > f, f"收盘>MA{nf}"))
        if w_mid and m is not None:
            gates.append((close > m, f"收盘>MA{nm}"))
        if w_body and s is not None:
            gates.append((bot > s, f"实体底>MA{ns}"))
        if w_boxup:
            gates.append((top > ptop and bot > pbot, "箱体顶底双抬"))
        if w_m3up and a3 is not None and p3 is not None:
            gates.append((a3 > p3, f"MA{n3}上行"))
        if w_topup:
            gates.append((top > ptop, "实体顶抬高"))
        buy_why = [t for ok, t in gates if ok]
        buy_ok = bool(gates) and all(ok for ok, _ in gates)
        # ---- 卖出：开着的门禁任一成立 ----
        sell_why = []
        if s_mid and m is not None and close < m:
            sell_why.append(f"收盘破MA{nm}")
        if s_slow and s is not None and close < s:
            sell_why.append(f"收盘破MA{ns}")
        if s_boxdn and top < ptop and bot < pbot:
            sell_why.append("箱体顶底双降")
        if (bear_on and close < opn and bot < pbot + (ptop - pbot) * SR_BEAR_FRAC
                and a3 is not None and p3 is not None and a3 < p3):
            sell_why.append("阴线破上根实体下 1/5 且 MA3 下行")
        if s_topdn and top <= ptop:
            sell_why.append("实体顶未再抬高")
        # 同一根买卖同时成立时不标买：卖出是“该走”的强信号，标两个三角反而看不清
        side = "sell" if sell_why else ("buy" if buy_ok else "")
        if not side:
            continue
        # ---- 把条件落成份额：卖=持仓×sell_pct%，买=该腿可用额度×buy_pct% ----
        sig_qty, sig_amt, unit_note = 0.0, 0.0, ""
        if side == "sell":
            if qty > 1e-9:
                sig_qty = qty * _sell_pct
                sig_amt = sig_qty * close * (1 - _cost)
                qty -= sig_qty
                cash += sig_amt
            else:
                # 窗口内还没买过（仓位在窗口前就建好）——只给「该卖多少」一个可读的估算，
                # 不动名义账户（否则无仓卖出会凭空多出现金、后面的买入量被放大）；note 里标明是估算
                sig_qty = leg_cap * _buy_pct / close * _sell_pct
                sig_amt = sig_qty * close * (1 - _cost)
                unit_note = "窗口内无持仓，按满额持仓估算"
        else:
            avail = min(_each, cash) if _cmode == "each" else cash
            amt = avail * _buy_pct
            if amt <= 0.01:
                unit_note = "现金已用尽"
            else:
                sig_qty = amt * (1 - _cost) / close
                sig_amt = amt
                qty += sig_qty
                cash -= amt
        why = sell_why if side == "sell" else buy_why
        note = " + ".join(why[:3])
        out.append({"at": at, "side": side, "side_name": "买入" if side == "buy" else "卖出",
                    "price": round(close, 4), "sym": sym, "why": why,
                    "qty": round(sig_qty, 4), "amount": round(sig_amt, 2),
                    "pos": round(qty, 4), "cash": round(cash, 2),
                    "note": note + (" · " + unit_note if unit_note else "")})
    return out


# 收盘根采信延迟（分钟）：行情源给的时间戳是「该根结束时刻」，一根刚过结束时刻时上游数据还是半成品
# （实测 12:26 扫到的 12:30 那根收盘价随后会变），此时判出的买卖点收盘后复算可能不成立。
# 因此落库与推送都要等「结束时刻 + 这个延迟」之后才采信，宁可晚 2 分钟，不发假信号。
PUSH_CONFIRM_MIN = 2


def _push_points_store(con, rule, src, trades):
    # 把一次计算结果里「已收盘」的买卖点写进快照表：同条件同一点只刷新价格/数量/备注，
    # 这次没算出来的旧点（区间或行情修正后消失的）一并清掉，保证一份 cond 就是一份自洽快照。
    # 返回落库点数；未收盘的当根不写（与推送同一道时序门禁），取数失败时不动库里已有的点
    _push_points_ensure(con)
    a, b = (rule.get("pairs") or [["", ""]])[0]
    cond = _push_cond(rule, src)
    rid = int(rule["id"])
    now_dt = _mkt_now(_mkt_of(a))
    now = _beijing_now().strftime(TS_FMT)
    kept, rows = set(), []
    for t in trades or []:
        dt = _push_dt(t.get("date"))
        if dt is None or dt > now_dt - datetime.timedelta(minutes=PUSH_CONFIRM_MIN):
            continue   # 刚过结束时刻、上游还没定型的当根不落库，等它晚 2 分钟再采信
        at, side = str(t.get("date") or ""), str(t.get("side") or "")
        leg, sym = str(t.get("leg") or ""), str(t.get("sym") or "")
        if not at or not side or not sym:
            continue
        key = (at, side, leg)
        if key in kept:
            continue
        kept.add(key)
        rows.append((at, side, leg, sym, float(t.get("price") or 0), float(t.get("qty") or 0),
                     float(t.get("amount") or 0), str(t.get("note") or t.get("reason") or "")))
    old = con.execute("SELECT id, point_at, side, leg FROM push_points WHERE rule_id=? AND cond=?",
                      (rid, cond)).fetchall()
    gone = [r["id"] for r in old if (r["point_at"], r["side"], r["leg"]) not in kept]
    if gone:
        con.executemany("DELETE FROM push_points WHERE id=?", [(i,) for i in gone])
    for at, side, leg, sym, px, qty, amt, note in rows:
        hit = con.execute("SELECT id FROM push_points WHERE rule_id=? AND cond=? AND point_at=? "
                          "AND side=? AND leg=?", (rid, cond, at, side, leg)).fetchone()
        if hit:
            con.execute("UPDATE push_points SET sym=?, price=?, qty=?, amount=?, note=?, updated=? "
                        "WHERE id=?", (sym, px, qty, amt, note, now, hit["id"]))
        else:
            con.execute("INSERT INTO push_points(rule_id, cond, mode, p, pair_a, pair_b, label, "
                        "start_day, end_day, src, point_at, side, leg, sym, price, qty, amount, "
                        "note, created, updated) VALUES (" + ", ".join(["?"] * 20) + ")",
                        (rid, cond, str(rule.get("mode") or ""), str(rule.get("p") or ""), a, b,
                         str(rule.get("label") or ""), str(rule.get("start") or ""),
                         str(rule.get("end") or ""), str(src or ""), at, side, leg, sym,
                         px, qty, amt, note, now, now))
    return len(rows)


async def _push_points_recalc(rule, src=""):
    # 按这条提醒的当前条件重算并落库：保存改条件后立即刷新买卖点，不用等下一轮扫描
    a, b = (rule.get("pairs") or [["", ""]])[0]
    src = _push_rule_src(rule, src)   # 同样以规则级数据源优先
    if not a or not b:
        return {"ok": False, "error": "这条提醒没有标的"}
    calc = await bt_pair_calc(a, b, rule["p"], rule.get("start") or "", rule.get("end") or "",
                              src, float(rule.get("capital") or 100000.0), SR_EACH,
                              rule.get("mode") or "batch")
    if calc.get("error"):
        return {"ok": False, "error": str(calc.get("error"))}
    con = _conn()
    try:
        with con:
            n = _push_points_store(con, rule, src, calc["res"].get("trades"))
    finally:
        con.close()
    return {"ok": True, "n": n, "cond": _push_cond(rule, src),
            "cond_name": _push_cond_name(rule, src)}


def _push_points_counts(rules, src):
    # 记录列表上的「点 N」角标：n=当前条件下已落库的买卖点数，old=改条件前留下的条数
    try:
        _push_points_ensure()
        con = _conn()
        try:
            rows = con.execute("SELECT rule_id, cond, COUNT(1) AS c FROM push_points "
                               "GROUP BY rule_id, cond").fetchall()
        finally:
            con.close()
    except sqlite3.Error:
        return {}
    # 逐条按「这条自己的源」算 cond：规则级数据源不同，cond 签名也不同，点才对得上各自的快照
    cur = {str(r["id"]): _push_cond(r, _push_rule_src(r, src)) for r in rules}
    out = {}
    for row in rows:
        rid = str(row["rule_id"])
        c = cur.get(rid)
        if c is None:
            continue
        d = out.setdefault(rid, {"n": 0, "old": 0})
        d["n" if row["cond"] == c else "old"] += int(row["c"])
    return out


def _push_rules_view_p(rules, src):
    # 列表展示态 + 每条的买卖点计数（前端记录区直接显示「点 N」，不用逐条再请求）
    view = _push_rules_view(rules)
    cnt = _push_points_counts(rules, src)
    for v in view:
        v["points"] = cnt.get(v["id"], {"n": 0, "old": 0})
    return view


def _push_cfg():
    # 每轮重读：填完 token 不用重启服务就能生效；文件缺失/写坏都退回默认值，推送属旁路不拖累主链路
    cfg = dict(PUSH_DEFAULT)
    try:
        cfg.update(json.loads(PUSH_CFG_PATH.read_text(encoding="utf-8")))
    except Exception:
        pass
    # 去空白再比：老机器 push.json 里那份默认模板可能多/少几个空格（曾手工改过），
    # 逐字比较会漏，去掉所有空白后比较才认得出「这就是默认模板、不是用户自己写的」
    if "".join(str(cfg.get("last_msg") or "").split()) == "".join(_OLD_DEFAULT_LAST_MSG.split()):
        cfg["last_msg"] = DEFAULT_LAST_MSG   # 老默认模板 → 新版（两条腿各一行）
    pairs = []
    for pr in cfg.get("pairs") or []:
        if isinstance(pr, (list, tuple)) and len(pr) >= 2 and pr[0] and pr[1]:
            pairs.append([str(pr[0]), str(pr[1])])
    cfg["pairs"] = pairs
    cfg["p"] = cfg["p"] if cfg.get("p") in SR_LIMITS else "m60"
    # 档位以 mode 为准；老配置文件只有 full 布尔时按它推导，避免升级后口径漂移
    cfg["mode"] = _push_mode(cfg)
    cfg["days"] = int(cfg.get("days") or 3)
    cfg["poll"] = max(10, int(cfg.get("poll") or 30))
    cfg["rules"] = _push_db_rules()
    return cfg


def _push_dt(s):
    # 分钟档标签统一成 "YYYY-MM-DD HH:MM"（bt_lab 产出），解析失败返回 None。
    # 日线标签只有 "YYYY-MM-DD"：按当日收盘 16:00（港股/美东收盘）计——
    # 早先只认 16 位的串，日线一律解析成 None 被当成「未收盘」跳过，日线档的提醒实际上永远推不出去
    t = str(s or "")
    try:
        if len(t) >= 16:
            return datetime.datetime.strptime(t[:16], "%Y-%m-%d %H:%M")
        return datetime.datetime.strptime(t[:10], "%Y-%m-%d").replace(hour=16)
    except Exception:
        return None


async def _wx_send(title, body, head=True):
    # 四通道统一出口：返回 (ok, 说明)。未配置通道时直接返回 (False, "未配置")，由桌面通知兜底。
    # head=False：正文已自带标题（用户写了自定义模板），不再把默认标题拼在首行，免得多出一行
    cfg = _push_cfg()
    ch = (cfg.get("channel") or "").strip().lower()
    text = f"{title}\n{body}" if head else body
    try:
        async with httpx.AsyncClient(timeout=15, trust_env=False) as cli:  # trust_env=False：不读系统代理
            if ch == "serverchan" and cfg.get("serverchan"):
                r = await cli.post(f"https://sctapi.ftqq.com/{cfg['serverchan'].strip()}.send",
                                   data={"title": title, "desp": body.replace("\n", "\n\n")})
                j = r.json() if r.content else {}
                return (j.get("code") == 0, str(j.get("message") or r.status_code))
            if ch == "pushplus" and cfg.get("pushplus"):
                r = await cli.post("https://www.pushplus.plus/send",
                                   json={"token": cfg["pushplus"].strip(), "title": title,
                                         "content": body.replace("\n", "<br>"), "template": "html"})
                j = r.json() if r.content else {}
                return (j.get("code") == 200, str(j.get("msg") or r.status_code))
            if ch == "wxpusher" and cfg.get("wxpusher_app"):
                uid = (cfg.get("wxpusher_uid") or "").strip()
                r = await cli.post("https://wxpusher.zjiecode.com/api/send/message",
                                   json={"appToken": cfg["wxpusher_app"].strip(), "content": text,
                                         "summary": title[:99], "contentType": 1,
                                         "uids": [uid] if uid else []})
                j = r.json() if r.content else {}
                return (j.get("code") == 1000, str(j.get("msg") or r.status_code))
            if ch == "wecom" and cfg.get("wecom"):
                r = await cli.post(cfg["wecom"].strip(), json={"msgtype": "text", "text": {"content": text}})
                j = r.json() if r.content else {}
                return (j.get("errcode") == 0, str(j.get("errmsg") or r.status_code))
            if ch in ("feishu", "lark") and cfg.get("feishu"):
                msg = {"msg_type": "text", "content": {"text": text}}
                sec = (cfg.get("feishu_secret") or "").strip()
                if sec:  # 机器人开了「签名校验」才需要：sign = base64(hmac_sha256(key="ts\nsecret", msg=""))
                    ts = str(int(time.time()))
                    msg["timestamp"] = ts
                    msg["sign"] = base64.b64encode(hmac.new(f"{ts}\n{sec}".encode("utf-8"),
                                                            b"", hashlib.sha256).digest()).decode()
                r = await cli.post(cfg["feishu"].strip(), json=msg)
                j = r.json() if r.content else {}
                ok = j.get("code") == 0 or j.get("StatusCode") == 0
                return (ok, str(j.get("msg") or j.get("StatusMessage") or r.status_code))
    except Exception as e:
        return (False, f"{type(e).__name__}: {e}")
    return (False, "未配置通道")


def _push_mark(con, key):
    con.execute("INSERT OR IGNORE INTO push_sent(k, at) VALUES (?, ?)", (key, _beijing_now().strftime(TS_FMT)))


async def _push_run_rule(con, cfg, rule):
    # 单条提醒记录的扫描：取数窗口与引擎都走 bt_pair_calc（与反手页同一个函数、同一份参数：
    # src / 档位 / 周期 / 上下标的 / 时间范围），因此页面画出什么买卖点，飞书就推什么；
    # 只取「已收盘且没推过」的成交，首次扫描只写基线不推历史
    st = {"events": [], "baseline": [], "err": None}
    mode, p, rid = rule["mode"], rule["p"], rule["id"]
    # 取数源：这条提醒自己钉了的就用它（如「3倍黄金」钉东财），否则跟随全局
    src = _push_rule_src(rule, cfg.get("src") or "")
    for a, b in rule["pairs"]:
        calc = await bt_pair_calc(a, b, p, rule.get("start") or "", rule.get("end") or "",
                                  src, float(rule.get("capital") or 100000.0),
                                  SR_EACH, mode)
        if calc.get("error"):
            st["err"] = f"{a}/{b} {calc.get('error')}"
            continue
        res = calc["res"]
        # 顺手把这次算出的买卖点落进快照表（只落已收盘的）：改条件前的旧点不丢，新旧可并存对照。
        # 写失败只跳过，不能连累推送主链路
        try:
            with con:
                _push_points_store(con, rule, src, res.get("trades"))
        except sqlite3.Error:
            pass
        initk = f"__init__|{rid}|{a}|{b}"
        first = con.execute("SELECT 1 FROM push_sent WHERE k=?", (initk,)).fetchone() is None
        now = _mkt_now(_mkt_of(a))
        for t in res.get("trades") or []:
            dt = _push_dt(t.get("date"))
            if dt is None or dt > now - datetime.timedelta(minutes=PUSH_CONFIRM_MIN):
                continue   # 未收盘或刚收盘还没定型：不推，避免与买卖点表对不上
            if dt < now - datetime.timedelta(days=cfg["days"]):  # 停机太久的旧成交不补推
                continue
            # 键里带记录 id：同一标的同一时刻在不同档位/周期下各推各的，不会互相吞掉
            key = f"{rid}|{a}|{b}|{t['date']}|{t['side']}|{t['leg']}"
            if con.execute("SELECT 1 FROM push_sent WHERE k=?", (key,)).fetchone():
                continue
            _push_mark(con, key)
            ev = {"rule": rid, "pair": f"{a}/{b}", "date": t["date"], "side": t["side"],
                  "sym": t.get("sym"), "name": _sym_name(con, t.get("sym")),
                  "leg": t.get("leg"), "price": t["price"],
                  "amount": t.get("amount"), "note": t.get("note")}
            if first:
                st["baseline"].append(key)
                continue
            st["events"].append(ev)
        if first:
            _push_mark(con, initk)
    return st


def _name_local(con, sym):
    # 本地已有的中文名：先取卡片表里用户自己的命名，再退回种子名；查不到给空串。
    # 只读查询，纯展示用，查不到绝不影响推送主链路。
    s = str(sym or "")
    if not s:
        return ""
    for tb in ("cards", "cards_live"):
        try:
            r = con.execute(f"SELECT name FROM {tb} WHERE symbol=?", (s,)).fetchone()
            if r and r["name"]:
                return str(r["name"])
        except Exception:
            pass
    for k, n in SEED_CARDS:
        if k == s:
            return n
    return ""


def _sym_name(con, sym):
    # 推送正文里要写清“是哪个标的”：本地解析不到就退回代码本身
    return _name_local(con, sym) or str(sym or "")


# 代码→中文名的进程内缓存（反手页标题与飞书标题共用）：空串也缓存，免得对上游也没有名字的代码反复去问
_NAME_MEM = {}

_CJK_RE = re.compile(r"[\u4e00-\u9fff]")
# 上游（腾讯/东财）只给英文全名的美股标的：本表补中文名，以后遇到新的往下加一行即可
US_CN_NAMES = {
    "usGLLD": "三倍做多黄金ETN",   # MicroSectors Gold 3X Leveraged ETN
    "usDULL": "三倍做空黄金ETN",   # MicroSectors Gold -3X Inverse Leveraged ETN
}


def _cn_name(name):
    # 只认含中文的简称：腾讯对美股常给「Bank Of Montreal Microsectors Gold 3X Leveraged」这种英文全名，
    # 写进提醒又长又难认，故纯英文一律当没有名字（调用方退回只写代码）；中文名后面还挂的英文发行商
    # 后缀（-Direxion / -MicroSectors / -ProShare）也去掉，只留认得出的中文部分
    s = " ".join(str(name or "").split())
    if not s or not _CJK_RE.search(s):
        return ""
    m = re.match(r"^(.+?)[\s\-－—]+[A-Za-z][A-Za-z0-9.+\-]*$", s)
    if m and len(_CJK_RE.findall(m.group(1))) >= 2:
        s = m.group(1)
    return s.strip()


async def _sym_names(syms):
    # 中文名解析的唯一事实源：卡片命名 → 种子名 → 人工表(美股) → 东财搜索 → 腾讯报价 → 代码本身。
    # 前端 /api/names 与飞书推送标题都走这里；上游不通时退回本地结果，绝不影响主链路。
    want = [s for s in dict.fromkeys(str(x or "") for x in syms) if s]
    out, miss = {}, []
    con = _conn()
    try:
        for s in want:
            v = _name_local(con, s)
            if v:
                out[s] = _cn_name(v) or v
            elif US_CN_NAMES.get(s):
                out[s] = US_CN_NAMES[s]
            elif s in _NAME_MEM:
                out[s] = _NAME_MEM[s] or s
            else:
                miss.append(s)
    finally:
        con.close()
    # 美股先问东财搜索：它的简称最贴近中文习惯（SOXL → 三倍做多半导体ETF），而腾讯 qt 对一部分
    # ETF 只给英文全名（GLLD → Bank Of Montreal Microsectors Gold 3X Leveraged）
    for s in [x for x in miss if x.startswith("us") and not _NAME_MEM.get(x)]:
        try:
            d = await get_json(f"{EM_SUGGEST}?input={quote(s[2:])}&type=14&count=5&token={EM_TOKEN}")
        except Exception:
            continue
        for r in (d.get("QuotationCodeTable") or {}).get("Data") or []:
            if str(r.get("Code") or "").upper() != s[2:].upper():
                continue
            v = _cn_name(r.get("Name"))
            if v:
                _NAME_MEM[s] = v   # 拿不到中文名不落缓存，留给腾讯再试一次
            break
    rest = [s for s in miss if not _NAME_MEM.get(s)]
    for i in range(0, len(rest), 40):
        try:
            txt = await get_text(QT + ",".join(rest[i:i + 40]), gbk=True)
        except Exception:
            continue  # 上游不通：下面按未命中处理
        for line in txt.split(";"):
            if "=" not in line or '"' not in line:
                continue
            var, _, body = line.partition("=")
            f = body.split('"')[1].split("~")
            sym = var.strip().removeprefix("v_")
            if len(f) > 1:
                _NAME_MEM[sym] = _cn_name(f[1])   # 空串也缓存：确认过没中文名，不必每轮再问
    for s in miss:
        out[s] = _NAME_MEM.get(s) or s
    return out


def _push_title(rule, names=None):
    # 标题口径（用户要求加中文）：哪一组 + 两只标的的中文名 + 周期；显示名留空时不加括号
    pair = (rule.get("pairs") or [["", ""]])[0]
    a, b = (list(pair) + ["", ""])[:2]
    nm = names or {}
    cn = f"{nm.get(a) or a}/{nm.get(b) or b}"
    gname = str(rule.get("label") or "").strip()
    head = f"{gname}（{cn}）" if gname and cn != f"{a}/{b}" else (gname or cn)
    return f"反手提醒 {head} {PUSH_PNAME.get(rule.get('p'), rule.get('p') or '')}"


def _push_msg(rule, events, names=None):
    # 口径：标题给「哪一组 + 中文名 + 周期」，正文每笔一行「代码 买入/卖出」（不写方向词/价格/判据）
    tag = _push_title(rule, names)
    lines = [f"{e.get('sym')} {'买入' if e.get('side') == 'buy' else '卖出'}" for e in events]
    lines.append(_push_src())  # 末行标来源，云端/本机同时推时一眼分清
    return tag, "\n".join(lines)


# ---------- 自定义消息模板 ----------
# 弹窗「自定义消息内容」里可以写 {{显示名}} {{策略项目}} {{K线周期}} {{标的1的买/卖时点}} 这类占位符，
# 每条提醒发送时按自己的档位/周期/标的各填各的值；占位符名对全角、大小写、空格都不敏感
_TPL_RE = re.compile(r"\{\{\s*([^{}]+?)\s*\}\}")


def _tpl_key(s):
    # 占位符名归一：全角字符（｛Ｋ１／ 等）转半角、去掉所有空白、转小写，于是「k线周期」= 「K线周期」
    t = "".join(chr(ord(c) - 0xFEE0) if 0xFF01 <= ord(c) <= 0xFF5E else c for c in str(s or ""))
    return "".join(t.split()).lower()


def _tpl_when(v):
    # 时点写法：分钟档到分钟（11-23 14:01），日线只有日期（11-23）
    s = str(v or "")
    return s[5:16] if len(s) >= 16 else s[5:10]


def _tpl_fullname(sym, cn):
    # 中英文名的写法：中文名在前、英文代码在后（如「南方两倍做多三星电子 hk07347」）；
    # 拿不到中文名时只写代码，避免出现「usXYZ usXYZ」或上游那种超长英文全名
    s = str(sym or "")
    n = str(cn or "").strip()
    return f"{n} {s}" if n and n != s else s


def _push_tpl_ctx(rule, names=None, trades=None, pos=None):
    # 一条提醒的模板变量表：显示名/策略项目/K线周期/标的1、2 及其买卖时点、持仓；查不到的时点写「无」
    pair = (rule.get("pairs") or [["", ""]])[0]
    a, b = (list(pair) + ["", ""])[:2]
    nm = names or {}
    p = rule.get("p") or ""
    lab = str(rule.get("label") or "").strip()
    ctx = {
        "显示名": lab or f"{a}/{b}",
        "策略项目": PUSH_MODES.get(rule.get("mode"), rule.get("mode") or ""),
        "K线周期": PUSH_PNAME.get(p, p),
        "标的": f"{a}/{b}",
        "时间": _beijing_now().strftime("%m-%d %H:%M"),
    }
    ctx["策略"] = ctx["策略项目"]
    ctx["档位"] = ctx["策略项目"]
    ctx["周期"] = ctx["K线周期"]
    for i, leg in ((1, "A"), (2, "B")):
        sym = a if leg == "A" else b
        trs = sorted((t for t in (trades or []) if str(t.get("leg") or "").upper() == leg),
                     key=lambda t: str(t.get("date") or ""))
        buy = next((t for t in reversed(trs) if t.get("side") == "buy"), None)
        sell = next((t for t in reversed(trs) if t.get("side") == "sell"), None)
        last = sell if (sell and (not buy or str(sell.get("date")) >= str(buy.get("date")))) else buy
        qty = None if pos is None else float(pos.get(leg) or 0)
        when = f"{_tpl_when(last.get('date'))} {'买入' if last.get('side') == 'buy' else '卖出'}" if last else "无"
        full = _tpl_fullname(sym, nm.get(sym))   # 中英文名：代码在前、中文名在后，查不到中文名就只写代码
        ctx[f"标的{i}"] = sym
        ctx[f"标的{i}代码"] = sym
        ctx[f"标的{i}名称"] = nm.get(sym) or sym
        ctx[f"标的{i}的中英文名"] = full
        ctx[f"标的{i}全称"] = full
        # 一条占位符直接写全「哪个标的 + 中英文名 + 买卖时点」，免得模板里自己拼
        ctx[f"标的{i}的中英文名+买/卖时点"] = f"{full} {when if when != '无' else '无信号'}"
        ctx[f"标的{i}的中英文名+买卖时点"] = ctx[f"标的{i}的中英文名+买/卖时点"]
        ctx[f"标的{i}的买/卖时点"] = when
        ctx[f"标的{i}的买卖时点"] = when
        ctx[f"标的{i}的买点"] = _tpl_when(buy.get("date")) if buy else "无"
        ctx[f"标的{i}的卖点"] = _tpl_when(sell.get("date")) if sell else "无"
        ctx[f"标的{i}的持仓"] = "—" if qty is None else ("持仓" if qty > 0 else "空仓")
    return {_tpl_key(k): v for k, v in ctx.items()}


def _push_tpl_render(text, ctx):
    # 未认识的占位符原样保留：写错时能在消息里直接看见，不会被悄悄替换成空串
    src = str(text or "").replace("｛", "{").replace("｝", "}")
    out, pos = [], 0
    for m in _TPL_RE.finditer(src):
        gap = src[pos:m.start()]
        # 两个占位符紧挨着写（{{标的1的…}}{{标的2的…}}）代入后会粘成「…卖出三倍做空…」：
        # 只在纯占位符相邻（gap 为空且前面已经代入过占位符）时补一个空格，
        # 用户自己写的分隔符（逗号/换行等）一律不动
        if not gap and pos > 0:
            out.append(" ")
        out.append(gap)
        out.append(str(ctx.get(_tpl_key(m.group(1)), m.group(0))))
        pos = m.end()
    out.append(src[pos:])
    return "".join(out)


async def _push_rule_now(rule, src=""):
    # 只读预演：与真推送同一个 bt_pair_calc、同一个时间范围，取「最后一根已收盘 K 线」上的信号。
    # 不写 push_sent、不发消息：只给「发测试消息」看当下到底该买还是该卖。
    a, b = rule["pairs"][0]
    src = _push_rule_src(rule, src)   # 这条自己钉了源就只听它的，预览/测试与真推送同源
    st = {"lines": [], "err": None, "at": ""}
    calc = await bt_pair_calc(a, b, rule["p"], rule.get("start") or "", rule.get("end") or "",
                              src or "", float(rule.get("capital") or 100000.0), SR_EACH,
                              rule.get("mode") or "batch")
    if calc.get("error"):
        st["err"] = calc.get("error")
        return st
    res, rows_a, rows_b = calc["res"], calc["rows_a"], calc["rows_b"]
    now = _mkt_now(_mkt_of(a))

    def last_done(rows):   # 与推送同口径：未收盘的当根不判
        for r in reversed(rows):
            dt = _push_dt(r[0])
            if dt is not None and dt <= now:
                return r[0]
        return ""

    la, lb = last_done(rows_a), last_done(rows_b)
    st["at"] = max(la, lb) if (la or lb) else ""
    # 全量成交都算进来（含当天还没收盘的那一根）：预览/测试要看的是「当下状态」，
    # 与引擎的持仓数（stats 里的 open_qty/short_qty）同口径；真推送只发已收盘的，由 push_scan_once 把关
    for t in res.get("trades") or []:
        if t["date"] not in (la, lb):
            continue
        st["lines"].append(f"{t.get('sym')} {'买入' if t['side'] == 'buy' else '卖出'}")
    # 每条腿的现状：无信号时也要能回答“两个标的到底哪个买过、哪个卖过、各自最近一次是什么时”
    legs_tr = {"A": [], "B": []}
    for t in res.get("trades") or []:
        legs_tr.setdefault(str(t.get("leg") or "").upper(), []).append(t)
    st["legs"] = []
    stats = res.get("stats") or {}   # 持仓数量在 stats 里（open_qty=A 腿、short_qty=B 腿），不在顶层
    for sym, leg, qty in ((a, "A", stats.get("open_qty") or 0), (b, "B", stats.get("short_qty") or 0)):
        trs = legs_tr.get(leg) or []
        buy = next((t for t in reversed(trs) if t["side"] == "buy"), None)
        sell = next((t for t in reversed(trs) if t["side"] == "sell"), None)
        bd = str(buy.get("date") or "")[5:16] if buy else ""
        sd = str(sell.get("date") or "")[5:16] if sell else ""
        if float(qty or 0) > 0:
            st["legs"].append(f"{sym} 持仓" + (f"（最近买入 {bd}）" if bd else ""))
        elif bd or sd:
            st["legs"].append(f"{sym} 空仓（最近买入 {bd or '无'}／卖出 {sd or '无'}）")
        else:
            st["legs"].append(f"{sym} 空仓（无交易记录）")
    # 结构化版（自定义消息模板要用）：两条腿的成交 + 各自持仓数，口径与上面的 legs 文案一致
    st["trades"] = [{"sym": t.get("sym"), "side": t["side"], "date": t["date"], "leg": t.get("leg")}
                    for t in res.get("trades") or []]
    st["pos"] = {"A": stats.get("open_qty") or 0, "B": stats.get("short_qty") or 0}
    return st


async def push_scan_once(cfg=None, only=None, send=True):
    # 扫一遍提醒记录：各自跑引擎 → 取「已收盘且没推过」的成交 → 先扣桌面通知、再推飞书。
    # only=规则 id 时只扫那一条（不管它是否停用）；send=False 只记账不发送——
    # 两者合起来给「去重测试」用：不往真飞书群发消息，但仍验证 push_sent 的去重链路。
    cfg = cfg or _push_cfg()
    rules = ([r for r in cfg["rules"] if r["id"] == str(only)] if only
             else [r for r in cfg["rules"] if r["on"]])
    st = {"channel": cfg.get("channel") or "", "rules": _push_rules_view(rules),
          "events": [], "baseline": [], "sent": [], "texts": [], "err": None, "send": bool(send)}
    if not rules:
        return st
    con = _conn()
    con.execute("CREATE TABLE IF NOT EXISTS push_sent (k TEXT PRIMARY KEY, at TEXT NOT NULL)")
    try:
        for rule in rules:
            r = await _push_run_rule(con, cfg, rule)
            con.commit()  # 先落盘再推送：推送失败也不会下轮重复推已标记的笔
            if r["err"]:
                st["err"] = r["err"]
            st["baseline"] += r["baseline"]
            st["events"] += r["events"]
            if not r["events"]:
                continue
            names = await _sym_names(rule["pairs"][0])
            title, body = _push_msg(rule, r["events"], names)
            tpl = str(cfg.get("last_msg") or "").strip()
            if tpl:  # 弹窗里写了自定义文案：按这条提醒的变量填好再发（占位符之外照原样，末尾仍带来源行）
                body = _push_tpl_render(tpl, _push_tpl_ctx(rule, names, r["events"], None)) + "\n" + _push_src()
            st["texts"].append({"rule": rule["id"], "title": title, "body": body})
            if not send:   # 只记账不发送（去重测试专用）
                st["sent"].append({"rule": rule["id"], "ok": None, "msg": "send=0：仅记账未发送"})
                continue
            if cfg.get("toast"):
                _toast(title, body)
            ok, msg = await _wx_send(title, body, head=not tpl)   # 自定义模板已有自己的抬头，不再叠默认标题行
            st["sent"].append({"rule": rule["id"], "ok": ok, "msg": msg})
    finally:
        con.close()
    return st


async def _push_loop():
    # 每 poll 秒重扫一次：分钟档只有新 K 线收盘（且过 PUSH_CONFIRM_MIN 定型窗）后才可能出新成交，
    # 刚收盘的当根在扫描里被“结束时刻 + PUSH_CONFIRM_MIN”过滤掉，避免拿半成品收盘价发假信号。
    # 再加一道“当地交易时段”门禁（8:50~16:40 含尾盘余量）：夜里不空转，省上游请求也避免无谓限流
    while True:
        try:
            cfg = _push_cfg()
            if any(_push_mkt_open(_mkt_of(pr[0]))
                   for r in cfg["rules"] if r["on"] for pr in r["pairs"]):
                await push_scan_once(cfg)
        except Exception:
            pass  # 推送属旁路功能，任何异常都不能影响行情主链路
        _PUSH_BEAT["n"] += 1
        _PUSH_BEAT["at"] = _beijing_now().strftime(TS_FMT)
        await asyncio.sleep(_push_cfg()["poll"])


def _push_mkt_open(mkt):
    # 当地周一~周五 8:50~16:40 算可扫（A股/港股/美股统一口径，节假日靠“无新 K 线”自然跳过）
    lt = _mkt_now(mkt)
    if lt.weekday() >= 5:
        return False
    m = lt.hour * 60 + lt.minute
    return 8 * 60 + 50 <= m <= 16 * 60 + 40


@app.on_event("startup")
async def _start_push_loop():
    asyncio.create_task(_push_loop())


def _push_remember_msg(text):
    # 记住「最近一次真正发出去的自定义消息」：写进 push.json 的 last_msg，由 /api/push/cfg 回填给弹窗；
    # 只存在服务端，换浏览器/换端口/重开页面都还在（localStorage 是按 origin 存的，换入口就丢）
    raw = _push_load_raw()
    raw["last_msg"] = str(text or "")[:300]
    try:
        PUSH_CFG_PATH.write_text(json.dumps(raw, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


# 弹窗表单 → 一条临时提醒：先取列表里载入的那条（保留它的资本等字段），再用表单上的档位/周期/标的/显示名覆盖。
# 「预览消息」与「发测试消息」共用这一份，未保存也按眼前的值算，两边口径不会跑偏。
def _push_rule_from_form(cfg, id, mode, p, pair_a, pair_b, label, start=None, end=None, src=None):
    rid = str(id or "").strip()
    rule = next((r for r in cfg["rules"] if r["id"] == rid), None) if rid else None
    rule = dict(rule or {"id": rid, "mode": cfg["mode"], "p": cfg["p"],
                         "pairs": cfg["pairs"], "label": "", "capital": cfg["capital"],
                         "start": "", "end": "", "src": ""})
    if not rule.get("pairs"):
        rule["pairs"] = [["usSOXL", "usSOXS"]]
    if mode in PUSH_MODES:
        rule["mode"] = mode
    if p in SR_LIMITS:
        rule["p"] = p
    a, b = _push_sym(pair_a), _push_sym(pair_b)
    if a and b and a != b:
        rule["pairs"] = [[a, b]]
    if label.strip():
        rule["label"] = label.strip()[:16]
    # 时间范围：弹窗没传就沿用这条记录存着的那份（预演/测试与真推送同一个窗口）
    if start is not None:
        rule["start"] = _push_day_param(start)
    if end is not None:
        rule["end"] = _push_day_param(end)
    # 数据源：弹窗里选的这条自己的源（未保存也按眼前的值算）；没传就沿用记录里存着的
    if src is not None:
        s = str(src or "").strip().lower()
        rule["src"] = s if s in ("sina", "em") else ""
    return rule


@app.get("/api/push/preview")
async def push_preview(text: str = "", id: str = "", mode: str = "", p: str = "",
                       pair_a: str = "", pair_b: str = "", label: str = "",
                       start: str = None, end: str = None, src: str = None):
    # 只算不发：拿同一条提醒的只读预演跑引擎（不写 push_sent、不弹通知、不推飞书），
    # 把占位符按「两条腿各自的最近买/卖时点」真实填好回给弹窗预览——不再用假时点。
    cfg = _push_cfg()
    rule = _push_rule_from_form(cfg, id, mode, p, pair_a, pair_b, label, start, end, src)
    names = await _sym_names(rule["pairs"][0])
    now = await _push_rule_now(rule, cfg.get("src") or "")
    ctx = _push_tpl_ctx(rule, names, now.get("trades"), now.get("pos"))
    return {"ok": not now.get("err"), "custom": True,
            "title": _push_title(rule, names),
            "rendered": _push_tpl_render(text, ctx),
            "warn": now.get("err") or "", "at": now.get("at") or "",
            "legs": list(now.get("legs") or []),
            "src": _push_src()}


@app.get("/api/push/test")
async def push_test(text: str = "", id: str = "", mode: str = "", p: str = "",
                    pair_a: str = "", pair_b: str = "", label: str = "",
                    start: str = None, end: str = None, src: str = None):
    # 两种口径：
    # ① text 非空 → 用户在弹窗里写了自定义内容（可含 {{占位符}}），按「当前这条设置」逐项填好再发（末尾补来源行），
    #    不再按每条提醒各发一份现状；
    # ② text 为空 → 原行为：每条启用的提醒各发一条（用自己的显示名当标题，正文给信号或不发了的现状）
    cfg = _push_cfg()
    custom = (text or "").strip()
    _push_remember_msg(custom)   # 留空也记一条空串：弹窗下次打开跟着「最近一次实际发出」的状态走
    if custom:
        # 填值用的提醒：弹窗里载入的那条记录，再用表单上的值覆盖（未保存也能按眼前的值计算）
        rule = _push_rule_from_form(cfg, id, mode, p, pair_a, pair_b, label, start, end, src)
        names = await _sym_names(rule["pairs"][0])
        now = await _push_rule_now(rule, cfg.get("src") or "")   # 同一条提醒的只读预演：拿到两条腿各自的最近买/卖时点
        body_txt = _push_tpl_render(custom, _push_tpl_ctx(rule, names, now.get("trades"), now.get("pos")))
        head = _push_title(rule, names)
        body = body_txt + "\n" + _push_src()
        _toast(head, body)
        ok, msg = await _wx_send(head, body, head=False)   # 自定义内容：正文就是模板渲染+来源行，不叠默认标题
        return {"channel": cfg.get("channel") or "", "ok": bool(ok), "custom": True,
                "rendered": body_txt, "warn": now.get("err") or "",
                "src": _push_src(), "msg": str(msg),
                "sent": [{"rule": rule.get("id") or "", "ok": bool(ok), "msg": str(msg), "text": body}],
                "rules": _push_rules_view([r for r in cfg["rules"] if r["on"]]),
                "heartbeat": dict(_PUSH_BEAT)}
    rs = [r for r in cfg["rules"] if r["on"]]
    sent = []
    for r in rs:
        head = _push_title(r, await _sym_names(r["pairs"][0]))   # 测试消息与真推送同口径：带标的中文名
        now = await _push_rule_now(r)
        if now["err"]:
            lines = [now["err"]]
        elif now["lines"]:
            lines = list(now["lines"])
        else:
            at = f"（截至 {(now.get('at') or '')[-11:]}）" if now.get("at") else ""
            # 无信号时把两条腿各自的现状写清楚：哪个在持仓买过、哪个已卖出
            lines = [f"无信号{at}"] + list(now.get("legs") or [])
        body = "\n".join(lines + [_push_src()])  # 测试消息同样标来源，便于核验是哪一端发出的
        _toast(head, body)
        ok, msg = await _wx_send(head, body)
        sent.append({"rule": r["id"], "ok": ok, "msg": msg, "text": f"{head}\n{body}"})
    return {"channel": cfg.get("channel") or "",
            "ok": all(s["ok"] for s in sent) if sent else False,
            "src": _push_src(),
            "msg": "；".join(str(s["msg"]) for s in sent) or "当前没有启用的提醒",
            "sent": sent, "rules": _push_rules_view(rs), "heartbeat": dict(_PUSH_BEAT)}


@app.get("/api/push/scan")
async def push_scan(only: str = "", send: int = 1):
    # 手动扫一次：返回本次将推的成交、首次基线数量、发送结果与心跳（用来验证后台循环真的在跑）。
    # only=规则 id 只扫那一条；send=0 只记账不发送（去重自测用，不会往飞书群发消息）
    st = await push_scan_once(only=only or None, send=bool(send))
    st["heartbeat"] = dict(_PUSH_BEAT)
    return st


@app.get("/api/push/replay")
async def push_replay(mode: str = "batch", p: str = "m60", pair_a: str = "", pair_b: str = "",
                      start: str = "", end: str = "", src: str = "", capital: float = 100000.0):
    # 只读复算：完全按一条提醒的参数跑 bt_pair_calc（不写库、不发送）。
    # 给「页面与推送逐点一致」的对账用：与 /api/backtest?tf=sr5&pair= 同参时，trades 必须逐笔相同
    if mode not in PUSH_MODES:
        raise HTTPException(400, "策略项目只支持 full / batch / half")
    if p not in SR_LIMITS:
        raise HTTPException(400, "K线周期只支持 m1 / m5 / m15 / m30 / m60 / day")
    a, b = _push_sym(pair_a), _push_sym(pair_b)
    if not a or not b or a == b:
        raise HTTPException(400, "请给出两个不同的标的")
    s0, e0 = _push_day_param(start), _push_day_param(end)
    calc = await bt_pair_calc(a, b, p, s0, e0, (src or "").strip().lower(),
                              float(capital or 100000.0), SR_EACH, mode)
    if calc.get("error"):
        return {"error": calc["error"], "trades": [], "stats": {}}
    res = calc["res"]
    return {"ok": True, "pair": f"{a}/{b}", "mode": mode, "p": p, "start": s0, "end": e0,
            "trades": [{"date": t["date"], "side": t["side"], "leg": t.get("leg"),
                        "sym": t.get("sym"), "price": t["price"], "qty": t.get("qty"),
                        "note": t.get("note")} for t in res.get("trades") or []],
            "stats": res.get("stats") or {}, "src": _push_src()}


@app.get("/api/strategies")
async def strategies_list():
    # 三档策略规则的唯一下发源：反手页三个策略按钮与提醒弹窗的「策略项目」都由它驱动，
    # 页面、回测、提醒扫描/重算四处跑的也是同一张表里的规则（见 bt_pair_calc）
    _push_modes_load()
    return {"strategies": _strategy_view(_strategy_list())}


@app.get("/api/push/cfg")
async def push_cfg_get():
    # 提醒设置弹窗的回填源：档位/周期/标的对 + 通道是否已配好（不回显 webhook 全文，只给布尔）
    _push_modes_load()
    cfg = _push_cfg()
    # 回填口径：优先第一条提醒策略（策略已入库，顶层 mode/p/pairs 只是兼容字段，迁移后会被清空）
    f0 = cfg["rules"][0] if cfg["rules"] else None
    pr = f0["pairs"][0] if f0 else (cfg["pairs"] or [["", ""]])[0]
    cur_mode = f0["mode"] if f0 else cfg["mode"]
    return {"mode": cur_mode, "mode_name": PUSH_MODES.get(cur_mode, cur_mode),
            "p": f0["p"] if f0 else cfg["p"], "pairs": cfg["pairs"],
            # msg：最近一次发出去的自定义消息原文；null = 这张库里还没有记录（前端退回落本机草稿）
            "msg": cfg.get("last_msg"),
            "pair_a": pr[0] if pr else "", "pair_b": pr[1] if len(pr) > 1 else "",
            "label": (f0.get("label") or "") if f0 else "",
            "channel": cfg.get("channel") or "",
            "feishu": bool((cfg.get("feishu") or "").strip()),
            "capital": cfg["capital"], "poll": cfg["poll"], "toast": bool(cfg.get("toast")),
            "src": cfg.get("src") or "",
            "rules": _push_rules_view_p(cfg["rules"], cfg.get("src") or ""),
            "sync": dict(_PUSH_SYNC),   # 最近一次本地→云端规则同步的结果（ok/msg/at）
            "cloud": bool((cfg.get("cloud_url") or "").strip()) or _DEPLOY_CFG.exists(),
            "modes": [{"k": k, "t": v} for k, v in PUSH_MODES.items()],
            "strategies": _strategy_view(_strategy_list()),
            "periods": [{"k": k, "t": PUSH_PNAME[k]} for k in SR_LIMITS if k in PUSH_PNAME]}


def _push_load_raw():
    # 读 push.json 原始字典：只为了保留通道密钥、poll、days 等与提醒记录无关的字段
    try:
        cur = json.loads(PUSH_CFG_PATH.read_text(encoding="utf-8"))
        return cur if isinstance(cur, dict) else {}
    except Exception:
        return {}


def _push_rule_save(payload):
    # 新增/修改一条提醒策略（唯一事实源是 cards.db 的 push_rules 表）：带 id 即改那一条，不带则新增；
    # 档位+周期+上下标的完全相同视为同一条，只置为启用并刷新时间，不堆重复行
    mode = str(payload.get("mode") or "").strip().lower()
    if mode not in PUSH_MODES:
        raise HTTPException(400, "策略项目只支持 full / batch / half")
    p = str(payload.get("p") or "").strip()
    if p not in SR_LIMITS:
        raise HTTPException(400, "K线周期只支持 m1 / m5 / m15 / m30 / m60 / day")
    a = _push_sym(payload.get("pair_a"))
    b = _push_sym(payload.get("pair_b"))
    if not a or not b:
        raise HTTPException(400, "请把上方与下方标的都填上")
    if a == b:
        raise HTTPException(400, "上下两个标的不能是同一只")
    rid = str(payload.get("id") or "").strip()
    if rid and not rid.isdigit():
        raise HTTPException(404, "没有这条提醒策略（可能已被删除）")
    # 显示名：推送标题里用来区分标的组，如「3倍半导体」「2倍三星」；留空则推送时退回 A/B 代码
    label = str(payload.get("label") or "").strip()[:16]
    # 时间范围：与反手页上的「开始/结束日期」是同一对参数（空串=不限），推送取数时原样传给 kline
    st_day = _push_day_param(payload.get("start"))
    en_day = _push_day_param(payload.get("end"))
    if st_day and en_day and st_day > en_day:
        raise HTTPException(400, "开始日期不能晚于结束日期")
    cap = None
    try:
        if payload.get("capital") is not None and float(payload["capital"]) > 0:
            cap = float(payload["capital"])
    except (TypeError, ValueError):
        pass
    # 规则级数据源：这条提醒自己的取数源（空=跟随全局 push.json 的 src）。
    # 不传这个字段（老页面/云端老版本）就保持原值不动，免得顺手把钉好的源清掉
    has_src = "src" in (payload or {})
    r_src = str(payload.get("src") or "").strip().lower()
    if r_src not in ("", "sina", "em"):
        raise HTTPException(400, "数据源只支持 跟随全局 / sina / em")
    now = _beijing_now().strftime(TS_FMT)
    _push_rules_ensure()
    con = _conn()
    try:
        with con:
            if rid:   # 修改：整行覆盖该条（停用状态一并复位为启用）
                cur = con.execute("UPDATE push_rules SET mode=?, p=?, pair_a=?, pair_b=?, label=?, on_=1, "
                                  "start_day=?, end_day=?, src=CASE WHEN ? THEN ? ELSE src END, "
                                  "capital=COALESCE(?, capital), updated=? WHERE id=?",
                                  (mode, p, a, b, label, st_day, en_day, 1 if has_src else 0, r_src,
                                   cap, now, int(rid)))
                if not cur.rowcount:
                    raise HTTPException(404, "没有这条提醒策略（可能已被删除）")
                newid = int(rid)
            else:
                hit = con.execute("SELECT id FROM push_rules WHERE mode=? AND p=? AND pair_a=? AND pair_b=?",
                                  (mode, p, a, b)).fetchone()
                if hit:
                    con.execute("UPDATE push_rules SET on_=1, label=CASE WHEN ?<>'' THEN ? ELSE label END, "
                                "start_day=?, end_day=?, src=CASE WHEN ? THEN ? ELSE src END, "
                                "capital=COALESCE(?, capital), updated=? WHERE id=?",
                                (label, label, st_day, en_day, 1 if has_src else 0, r_src, cap, now,
                                 hit["id"]))
                    newid = hit["id"]
                else:
                    # 新建时允许显式带 on=false（自测/预置一条不启用的规则），不带则启用
                    on0 = 0 if payload.get("on") is False else 1
                    cur = con.execute("INSERT INTO push_rules(mode, p, pair_a, pair_b, on_, capital, label, "
                                      "start_day, end_day, src, created, updated) "
                                      "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                      (mode, p, a, b, on0, cap or 100000.0, label, st_day, en_day,
                                       r_src, now, now))
                    newid = cur.lastrowid
    finally:
        con.close()
    rules = _push_db_rules()
    item = next((r for r in rules if r["id"] == str(newid)), None)
    raw = _push_load_raw()
    return {"ok": True, "rule": _push_rules_view([item])[0] if item else None,
            "rules": _push_rules_view_p(rules, raw.get("src") or ""),
            "channel": raw.get("channel") or "",
            "feishu": bool((raw.get("feishu") or "").strip())}


# ---------- 提醒规则的本地/云端联动 ----------
# 页面只改本地 push_rules，随后把「整张规则表」推给云端，云端整体替换自己的表——
# 两端规则表始终一致；云端不自己编规则，只按收到的那份执行（飞书消息跟服务器脚本同一份判定）。
_REPO_DIR = Path(__file__).resolve().parent.parent
_DEPLOY_CFG = _REPO_DIR / "_deploy" / "deploy.json"
_PUSH_SYNC = {"at": "", "ok": None, "msg": "尚未同步"}


def _push_rules_export():
    # 本地规则表 → 可直接发给云端的纯数据（整条规则，含时间范围与启用状态）
    out = []
    for r in _push_db_rules():
        a, b = r["pairs"][0]
        out.append({"mode": r["mode"], "p": r["p"], "pair_a": a, "pair_b": b,
                    "label": r.get("label") or "", "on": bool(r["on"]),
                    "capital": float(r["capital"]), "start": r.get("start") or "",
                    "end": r.get("end") or "", "src": r.get("src") or ""})
    return out


def _push_rules_apply(rules):
    # 用传进来的一整张规则表覆盖本地 push_rules（全量替换：多一条少一条都算不一致）。
    # 四元组（档位+周期+上下标的）相同的那条就地 UPDATE、保持原 id——push_sent 的去重键里带 id，
    # 每次同步都换号的话云端会把所有规则当新规则重写基线，同步前后那几笔新成交会被吞掉。
    # 非法行直接跳过；整事务写入，写坏不会留下半张表。返回最终表里的条数
    now = _beijing_now().strftime(TS_FMT)
    rows = []
    for r in rules or []:
        if not isinstance(r, dict):
            continue
        mode = str(r.get("mode") or "").strip().lower()
        p = str(r.get("p") or "").strip()
        a, b = _push_sym(r.get("pair_a")), _push_sym(r.get("pair_b"))
        if mode not in PUSH_MODES or p not in SR_LIMITS or not a or not b or a == b:
            continue
        try:
            cap = float(r.get("capital") or 100000.0)
        except (TypeError, ValueError):
            cap = 100000.0
        s0 = str(r.get("start") or "").strip()
        e0 = str(r.get("end") or "").strip()
        s0 = s0 if re.match(r"^\d{4}-\d{2}-\d{2}$", s0) else ""
        e0 = e0 if re.match(r"^\d{4}-\d{2}-\d{2}$", e0) else ""
        # 规则级数据源也一并同步：云端执行时必须与本机同源，否则两边算出的买卖点会对不上
        r0 = str(r.get("src") or "").strip().lower()
        r0 = r0 if r0 in ("sina", "em") else ""
        rows.append((mode, p, a, b, 1 if r.get("on", True) else 0, cap,
                     str(r.get("label") or "")[:16], s0, e0, r0, now, now))
    # 同一四元组只留第一条：表里没有唯一约束，重复行会让下面“补新增”插出第二条
    uniq, seen = [], set()
    for r in rows:
        if r[:4] in seen:
            continue
        seen.add(r[:4])
        uniq.append(r)
    rows = uniq
    _push_rules_ensure()
    con = _conn()
    try:
        with con:   # 单事务：先按四元组就地更新，再补新增、删多余，失败整张表回滚回原样
            cur = con.execute("SELECT id, mode, p, pair_a, pair_b FROM push_rules").fetchall()
            keep, adds = set(), []
            for row in rows:
                hit = next((x["id"] for x in cur
                            if x["id"] not in keep
                            and (x["mode"], x["p"], x["pair_a"], x["pair_b"]) == row[:4]), None)
                if hit is None:
                    adds.append(row)
                    continue
                keep.add(hit)
                con.execute("UPDATE push_rules SET on_=?, capital=?, label=?, start_day=?, end_day=?, "
                            "src=?, updated=? WHERE id=?",
                            (row[4], row[5], row[6], row[7], row[8], row[9], now, hit))
            gone = [x["id"] for x in cur if x["id"] not in keep]
            if gone:
                con.execute("DELETE FROM push_rules WHERE id IN (%s)" % ",".join("?" * len(gone)), gone)
                try:   # 规则被同步干掉后，它的买卖点快照也一并清（云端只执行规则，不保留无主点）
                    _push_points_ensure(con)
                    con.execute("DELETE FROM push_points WHERE rule_id IN (%s)"
                                % ",".join("?" * len(gone)), gone)
                except sqlite3.Error:
                    pass
            if adds:
                con.executemany("INSERT INTO push_rules(mode, p, pair_a, pair_b, on_, capital, label, "
                                "start_day, end_day, src, created, updated) "
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", adds)
            n = con.execute("SELECT COUNT(1) AS c FROM push_rules").fetchone()["c"]
    finally:
        con.close()
    return int(n)


def _push_sync_out_enabled(cfg):
    # 只允许本机（Windows/macOS）向外推：云端跑在 Linux 上，只接收不外推，避免两端互相覆盖成环
    if sys.platform not in ("win32", "darwin"):
        return False
    v = cfg.get("sync_out")
    return True if v is None else bool(v)


def _push_sync_via_ssh(payload, token):
    # 云端 8000 没有公网映射（实测 103.236.73.68:8000 是别人的服务），所以走 SSH：
    # 把规则 JSON 用 SFTP 传到云端临时文件，再在云端本机 curl 打自己的 /api/push/rules/sync。
    # JSON 用 --data-binary @文件 传，避开引号在 shell 里被吃掉的问题
    try:
        import paramiko
    except Exception as e:
        return False, f"缺少 paramiko（{type(e).__name__}）"
    try:
        cfg = json.loads(_DEPLOY_CFG.read_text(encoding="utf-8"))
    except Exception as e:
        return False, f"读不到 _deploy/deploy.json（{type(e).__name__}）"
    tmp = Path(tempfile.gettempdir()) / "fund_push_rules.json"
    try:
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        cli = paramiko.SSHClient()
        cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        cli.connect(cfg["host"], port=int(cfg.get("port") or 22), username=cfg.get("user") or "root",
                    password=cfg.get("password") or "", timeout=20,
                    banner_timeout=20, auth_timeout=20)
        try:
            cli.get_transport().set_keepalive(15)
        except Exception:
            pass
        sftp = cli.open_sftp()
        sftp.put(str(tmp), "/tmp/fund_push_rules.json")
        sftp.close()
        safe = re.sub(r"[^A-Za-z0-9_.-]", "", str(token or ""))
        cmd = ("curl -s -m 30 -H 'Content-Type: application/json' -H 'X-Fund-Token: %s' "
               "--data-binary @/tmp/fund_push_rules.json http://127.0.0.1:8000/api/push/rules/sync" % safe)
        _si, so, se = cli.exec_command(cmd, timeout=60)
        out = so.read().decode("utf-8", "replace").strip()
        err = se.read().decode("utf-8", "replace").strip()
        cli.close()
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"
    try:
        j = json.loads(out)
    except Exception:
        return False, (out or err or "云端无回传")[:120]
    if j.get("ok"):
        return True, f"云端已应用 {j.get('applied')} 条规则"
    return False, str(j.get("detail") or j.get("error") or out)[:120]


async def _push_sync_cloud(reason=""):
    # 把本地整张规则表推给云端；任何失败只回传状态，绝不打断保存/启停/删除
    cfg = _push_cfg()
    payload = {"rules": _push_rules_export(), "src": cfg.get("src") or "",
               "token": cfg.get("sync_token") or "", "from": _push_src(),
               "at": _beijing_now().strftime(TS_FMT)}
    if not _push_sync_out_enabled(cfg):
        msg = "本端只接收、不外推（云端侧）"
        _PUSH_SYNC.update({"at": payload["at"], "ok": None, "msg": msg})
        return {"ok": None, "msg": msg, "at": payload["at"], "n": len(payload["rules"])}
    url = (cfg.get("cloud_url") or "").strip()
    try:
        if url:
            async with httpx.AsyncClient(timeout=10, trust_env=False) as cli:
                r = await cli.post(url.rstrip("/") + "/api/push/rules/sync", json=payload,
                                   headers={"X-Fund-Token": payload["token"]})
                j = r.json() if r.content else {}
            ok, msg = bool(j.get("ok")), f"HTTP {r.status_code} 应用 {j.get('applied')} 条"
        elif _DEPLOY_CFG.exists():
            ok, msg = await asyncio.to_thread(_push_sync_via_ssh, payload, payload["token"])
            if not ok:   # 跨境 SSH 偶发抖动：隔 2 秒重试一次，别让两端因一次超时就长期不一致
                await asyncio.sleep(2)
                ok2, msg2 = await asyncio.to_thread(_push_sync_via_ssh, payload, payload["token"])
                if ok2:
                    ok, msg = ok2, msg2 + "（重试成功）"
                else:
                    msg = f"{msg} / 重试：{msg2}"
        else:
            ok, msg = None, "未配置云端地址（push.json 的 cloud_url 为空，也没有 _deploy/deploy.json）"
    except Exception as e:
        ok, msg = False, f"{type(e).__name__}: {e}"
    msg = str(msg)[:160]
    _PUSH_SYNC.update({"at": payload["at"], "ok": ok, "msg": msg})
    return {"ok": ok, "msg": msg, "at": payload["at"], "n": len(payload["rules"]), "reason": reason}


@app.post("/api/push/rules/sync")
async def push_rules_sync(payload: dict, request: Request):
    # 云端接收端：拿本机推来的整张规则表整体替换自己的 push_rules（云端只执行、不自编规则）。
    # push.json 里配了 sync_token 就必须带对同一个值（头部 X-Fund-Token 或 body.token）
    cfg = _push_cfg()
    need = str(cfg.get("sync_token") or "").strip()
    got = str(request.headers.get("x-fund-token") or (payload or {}).get("token") or "").strip()
    if need and got != need:
        raise HTTPException(403, "规则同步令牌不匹配（两端 push.json 的 sync_token 要一致）")
    rules = (payload or {}).get("rules")
    if not isinstance(rules, list):
        raise HTTPException(400, "需要 {rules: [...]} 结构")
    n = _push_rules_apply(rules)
    src = str((payload or {}).get("src") or "").strip().lower()
    if src in ("", "sina", "em"):   # 数据源跟着一起同步：推送与页面的取数源也得是同一个
        raw = _push_load_raw()
        if (raw.get("src") or "") != src:
            raw["src"] = src
            try:
                PUSH_CFG_PATH.write_text(json.dumps(raw, ensure_ascii=False, indent=2), encoding="utf-8")
            except Exception:
                pass
    return {"ok": True, "applied": n, "src": src,
            "rules": _push_rules_view(_push_db_rules())}


@app.post("/api/push/sync")
async def push_sync_now():
    # 手动把本地规则表推给云端（页面保存时会自动推，这里用于重试/核对）
    return await _push_sync_cloud("manual")


@app.get("/api/push/rules")
async def push_rules_get():
    # 提醒策略记录列表：每条一个档位+周期+标的对，on=false 只是暂停该条，不删历史去重键
    cfg = _push_cfg()
    return {"ok": True, "rules": _push_rules_view_p(cfg["rules"], cfg.get("src") or ""),
            "channel": cfg.get("channel") or "",
            "feishu": bool((cfg.get("feishu") or "").strip())}


@app.post("/api/push/rules")
async def push_rules_add(payload: dict):
    # 新增/修改一条提醒：先落本地 push_rules，再把整张规则表推给云端（两端始终一致）
    res = _push_rule_save(payload)
    res["cloud"] = await _push_sync_cloud("save")
    return res


@app.post("/api/push/rules/on")
async def push_rules_on(payload: dict):
    # 暂停/恢复某条提醒：停用期间不扫描，重新启用后同样只对新出的成交生效（push_sent 去重键保留）
    rid = str(payload.get("id") or "").strip()
    on = bool(payload.get("on", True))
    if not rid.isdigit():
        raise HTTPException(404, "没有这条提醒策略")
    _push_rules_ensure()
    con = _conn()
    try:
        with con:
            cur = con.execute("UPDATE push_rules SET on_=?, updated=? WHERE id=?",
                              (1 if on else 0, _beijing_now().strftime(TS_FMT), int(rid)))
    finally:
        con.close()
    if not cur.rowcount:
        raise HTTPException(404, "没有这条提醒策略")
    raw = _push_load_raw()
    rules = _push_rules_view_p(_push_db_rules(), raw.get("src") or "")
    cloud = await _push_sync_cloud("on")
    return {"ok": True, "rules": rules, "cloud": cloud}


@app.post("/api/push/rules/del")
async def push_rules_del(payload: dict):
    # 删除某条提醒策略：连同它的去重键一起清（规则 id 自增不复用，留着旧键也永远不会再被命中，
    # 只会把 push_sent 越积越多；清掉后若重建同一配置，按新规则首扫基线处理）
    rid = str(payload.get("id") or "").strip()
    if not rid.isdigit():
        raise HTTPException(404, "没有这条提醒策略")
    _push_rules_ensure()
    con = _conn()
    try:
        with con:
            cur = con.execute("DELETE FROM push_rules WHERE id=?", (int(rid),))
            if cur.rowcount:
                try:
                    con.execute("DELETE FROM push_sent WHERE k LIKE ?", (f"{int(rid)}|%",))
                    con.execute("DELETE FROM push_sent WHERE k LIKE ?", (f"__init__|{int(rid)}|%",))
                except sqlite3.Error:
                    pass   # push_sent 还没建（从没扫过）时不影响删规则
                try:   # 买卖点快照跟着规则走：规则删了就不留无主的点
                    _push_points_ensure(con)
                    con.execute("DELETE FROM push_points WHERE rule_id=?", (int(rid),))
                except sqlite3.Error:
                    pass
    finally:
        con.close()
    if not cur.rowcount:
        raise HTTPException(404, "没有这条提醒策略")
    raw = _push_load_raw()
    rules = _push_rules_view_p(_push_db_rules(), raw.get("src") or "")
    cloud = await _push_sync_cloud("del")
    return {"ok": True, "rules": rules, "cloud": cloud}


@app.get("/api/push/points")
async def push_points_list(rule_id: str = "", limit: int = 500, hours: float = 0, k: int = 0):
    # 某条提醒的买卖点快照：hours>0 只看近 N 小时；hours=0（默认）看这条提醒自己的
    # 「时间范围」start_day ~ end_day/最新 —— 与主图跑的是同一段区间，买卖点才数得对。
    # 并按 A/B 两腿分开（A=上方标的、B=下方反向标的），前端右侧就按这两块展示。
    # k=1 时把这窗口内的 K 线一并带回来，前端右列直接用这份数据画两张小图——
    # 图与点表出自同一个窗口、同一个周期，才谈得上「图上看到的点能在库里逐行对上」
    # 每条点都带数据库主键 id，弹窗里显示的时点可以直接拿 id 去 cards.db 的 push_points 表对上
    cfg = _push_cfg()
    rid = str(rule_id or "").strip()
    rule = next((r for r in cfg["rules"] if r["id"] == rid), None)
    if not rule:
        raise HTTPException(404, "没有这条提醒策略（可能已被删除）")
    src = _push_rule_src(rule, cfg.get("src") or "")   # 这条自己钉了源就用它，否则跟随全局
    cond = _push_cond(rule, src)
    a, b = rule["pairs"][0]
    _push_points_ensure()
    con = _conn()
    try:
        rows = con.execute("SELECT * FROM push_points WHERE rule_id=? "
                           "ORDER BY point_at DESC, id DESC LIMIT ?",
                           (int(rid), max(1, min(int(limit or 500), 3000)))).fetchall()
        pts = [{"id": r["id"], "at": r["point_at"], "side": r["side"],
                "side_name": "买入" if r["side"] == "buy" else "卖出",
                "leg": r["leg"], "sym": r["sym"],
                "price": r["price"], "qty": r["qty"], "amount": r["amount"],
                "note": r["note"], "cond": r["cond"],
                "cond_name": _push_cond_name({"mode": r["mode"], "p": r["p"],
                                              "pairs": [[r["pair_a"], r["pair_b"]]],
                                              "start": r["start_day"], "end": r["end_day"]},
                                             r["src"]),
                "stale": 0 if r["cond"] == cond else 1} for r in rows]
    finally:
        con.close()
    # 中文名走 /api/names 同一条链（卡片名→种子名→腾讯简称）：只查 cards 表时未上过卡的标的
    # 会把代码原样当名字，图上一头就只有一串 hk07347
    names = await _sym_names([a, b])
    now_dt = _mkt_now(_mkt_of(a))
    since, until = _push_win_of(rule, now_dt, hours)
    pts = [x for x in pts if _push_in_win(x["at"], since, until)]
    # 去重：改条件前后算出的「同一腿/同一时刻/同一方向/同一价位」是同一笔，只留一条（倒序里新的在前）；
    # 价位不同说明两套策略结论不同，两条都留
    uniq, seen = [], set()
    for x in pts:
        k = (x["leg"], x["at"], x["side"], round(float(x["price"] or 0), 4))
        if k in seen:
            continue
        seen.add(k)
        uniq.append(x)
    pts = uniq
    # 规则信号与份额口径共用同一份表行与本金（本金取全局 push.json 的 capital，弹窗里可改）
    st_row = _strategy_get(rule["mode"]) or {}
    cap = float(cfg.get("capital") or 100000.0)
    legs = []
    for role, sym in (("A", a), ("B", b)):
        sub = [x for x in pts if (x["leg"] or "") == role or (not x["leg"] and x["sym"] == sym)]
        leg = {"role": role, "sym": sym, "name": names.get(sym) or sym,
               "buys": sum(1 for x in sub if x["side"] == "buy"),
               "sells": sum(1 for x in sub if x["side"] != "buy"),
               "points": sub}
        if k:   # 画图用的 K 线：取不到只让图空着，点表照样返回（列表是核对依据）
            try:
                kd = await kline(sym, rule["p"], _PUSH_KLINE_LIMIT.get(rule["p"], 300), "", "", src)
                raw_rows, raw_ind = kd.get("klines") or [], kd.get("ind") or {}
                leg["klines"], leg["ind"] = _push_kline_window(
                    raw_rows, raw_ind, since, rule["p"], until)
                leg["ksrc"] = kd.get("src") or src
                # 规则信号：拿完整 K 线（含窗口前的前一根与预热均线）逐根判，再只留窗口内的，
                # 这样窗口首根也能和它前一根比箱体，不会因为切片而少一条门禁；
                # 份额按该档 buy_pct/sell_pct 在名义账户里算出（同一腿两条腿各算各的）
                sig = _push_k_signals(st_row, raw_rows, raw_ind, sym, cap, since, until)
                leg["signals"] = [x for x in sig if _push_in_win(x["at"], since, until)]
                leg["sig_buys"] = sum(1 for x in leg["signals"] if x["side"] == "buy")
                leg["sig_sells"] = sum(1 for x in leg["signals"] if x["side"] == "sell")
            except Exception as e:   # 上游挠动/不支持该档：只记原因，不影响点表
                leg["klines"], leg["ind"], leg["ksrc"] = [], {}, ""
                leg["signals"], leg["sig_buys"], leg["sig_sells"] = [], 0, 0
                leg["kerr"] = str(e)[:120]
        legs.append(leg)
    return {"ok": True, "rule_id": rid, "label": rule.get("label") or "",
            "pair_a": a, "pair_b": b, "mode": rule["mode"], "p": rule["p"],
            "mode_name": st_row.get("name") or rule["mode"],
            "mode_note": st_row.get("note") or "",
            "sig_unit": {"capital": cap,
                         "leg_capital": round(cap / 2.0 if st_row.get("capital_mode") == "half_split" else cap, 2),
                         "buy_pct": float(st_row.get("buy_pct") or 100),
                         "sell_pct": float(st_row.get("sell_pct") or 100),
                         "each": float(st_row.get("each") or 0),
                         "capital_mode": st_row.get("capital_mode") or ""},
            "start": rule.get("start") or "", "end": rule.get("end") or "",
            "cond": cond, "cond_name": _push_cond_name(rule, src),
            "hours": float(hours or 0),
            "win": "hours" if float(hours or 0) > 0 else "range",
            "win_label": (f"近 {float(hours):g} 小时" if float(hours or 0) > 0 else
                          f"{rule.get('start') or '不限'} ~ {rule.get('end') or '最新'}"),
            "window": {"hours": float(hours or 0),
                       "since": since.strftime(TS_FMT) if since else "",
                       "until": until.strftime(TS_FMT) if until else "",
                       "now": now_dt.strftime(TS_FMT),
                       "tz": "美东" if _mkt_of(a) == "us" else "当地时间"},
            "n": len(pts), "cur": sum(1 for x in pts if not x["stale"]),
            "old": sum(1 for x in pts if x["stale"]),
            "legs": legs, "points": pts}


@app.post("/api/push/points/recalc")
async def push_points_recalc_api(payload: dict):
    # 按这条提醒已保存的条件重算一遍并落库：改完档位/周期/区间/标的后点一下就看到新点，不用等下一轮扫描
    cfg = _push_cfg()
    rid = str((payload or {}).get("id") or "").strip()
    rule = next((r for r in cfg["rules"] if r["id"] == rid), None)
    if not rule:
        raise HTTPException(404, "先保存这条提醒，再算它的买卖点")
    res = await _push_points_recalc(rule, cfg.get("src") or "")
    res["rule_id"] = rid
    return res


@app.post("/api/push/src")
async def push_src_set(payload: dict):
    # 反手页切「数据源」时同步过来：推送与页面同源，两边算出的买卖点才对得上。
    # 只改 push.json 的 src 一个字段，webhook 密钥与提醒记录原样保留；下一轮扫描即生效，不用重启
    v = str((payload or {}).get("src") or "").strip().lower()
    if v not in ("", "sina", "em"):
        raise HTTPException(400, "数据源只支持 sina / em")
    raw = _push_load_raw()
    raw["src"] = v
    try:
        PUSH_CFG_PATH.write_text(json.dumps(raw, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        raise HTTPException(500, f"写推送配置失败：{type(e).__name__}")
    cloud = await _push_sync_cloud("src")   # 数据源也要跟着同步：云端取数与页面同源
    return {"ok": True, "src": v, "cloud": cloud}


@app.post("/api/push/cfg")
async def push_cfg_set(payload: dict):
    # 老入口保留给旧页面：语义已改为「新增/启用一条提醒记录」，与 /api/push/rules 完全同源
    res = _push_rule_save(payload)
    res["cloud"] = await _push_sync_cloud("cfg")
    return res


# ---------- 数据同步：业务表整体导出/导入 JSON（cards.db 不入库，用 data/fund-data.json 跟代码走） ----------
def _sync_payload():
    """把 SYNC_TABLES 里的业务表整体导出成一个 JSON dict：tables 下每张表是行对象数组。
    只读当前库、不写任何东西；库里没有的表直接跳过（不补空数组，否则导入时会把老库不存在的表当空表处理）"""
    con = _conn()
    try:
        have = {r["name"] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        tables = {}
        for t in SYNC_TABLES:
            if t in have:
                tables[t] = [dict(r) for r in con.execute(f"SELECT * FROM {t}").fetchall()]
    finally:
        con.close()
    return {"app": "fund", "version": 1, "db": DB_PATH.name,
            "exported_at": datetime.datetime.now().strftime(TS_FMT), "tables": tables}


def _sync_apply(payload):
    """用 JSON 快照整体覆盖当前库的业务表：先整库备份，再在一个事务里逐表 DELETE + INSERT。
    表名按 SYNC_TABLES 白名单校验（脏 JSON 不能写到别的表），列名只取本库真实列（快照多的列忽略）。
    任一步出错整事务回滚，库文件退回导入前的备份即可。返回每张表的写入行数"""
    src = (payload or {}).get("tables")
    if not isinstance(src, dict) or not src:
        raise HTTPException(400, "没有找到可导入的数据：需要 {tables: {表名: [行...]}} 结构")
    bad = [t for t in src if t not in SYNC_TABLES]
    if bad:
        raise HTTPException(400, "未知数据表：" + ", ".join(bad))
    bak = DB_PATH.with_name(DB_PATH.name + ".bak-" + datetime.datetime.now().strftime("%Y%m%d-%H%M%S"))
    src_con, dst_con = sqlite3.connect(DB_PATH), sqlite3.connect(bak)
    try:
        with dst_con:
            src_con.backup(dst_con)  # 用 SQLite 官方备份 API，避免热拷贝拷到写了一半的页（.bak 已被 .gitignore 忽略）
    finally:
        dst_con.close()
        src_con.close()
    con = _conn()
    counts = {}
    try:
        with con:  # 单事务：任何一张表写坏都整体回滚，不会出现“导入一半”的半成品库
            for t, rows in src.items():
                cols = [r["name"] for r in con.execute(f"PRAGMA table_info({t})")]
                if not cols:
                    continue
                con.execute(f"DELETE FROM {t}")
                if not rows:
                    counts[t] = 0
                    continue
                keys = [k for k in rows[0] if k in cols]
                if not keys:
                    counts[t] = 0
                    continue
                sql = f"INSERT INTO {t} ({', '.join(keys)}) VALUES ({', '.join(['?'] * len(keys))})"
                con.executemany(sql, [tuple(r.get(k) for k in keys) for r in rows])
                counts[t] = len(rows)
    finally:
        con.close()
    return counts, bak


@app.get("/api/export")
async def api_export(write: int = 0):
    # 导出全部业务表：write=1 时同时落盘到 data/fund-data.json（该文件跟代码一起提交，换机器拉下来就能导入）
    d = _sync_payload()
    if write:
        DATA_FILE.parent.mkdir(parents=True, exist_ok=True)
        DATA_FILE.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")
        d["file"] = str(DATA_FILE)
        d["bytes"] = DATA_FILE.stat().st_size
        d["tables"] = {k: len(v) for k, v in d["tables"].items()}  # 落盘后只在响应里回行数，避免重复回传几百 KB
    return d


@app.post("/api/import")
async def api_import(payload: dict = None):
    # 导入 JSON 快照覆盖当前库；请求体为空则读 data/fund-data.json（换机器后的常规用法：git pull 后直接调本接口）
    if not payload:
        if not DATA_FILE.exists():
            return {"error": f"没有传请求体，且默认快照文件不存在：{DATA_FILE}"}
        payload = json.loads(DATA_FILE.read_text(encoding="utf-8"))
    counts, bak = _sync_apply(payload)
    return {"ok": True, "imported_at": datetime.datetime.now().strftime(TS_FMT),
            "source": (payload.get("exported_at") or "(请求体)"),
            "backup": str(bak), "counts": counts}

