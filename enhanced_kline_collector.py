"""
中国能建(601868)多周期K线数据采集系统 (Baostock版)
功能：
- 使用baostock获取30分钟、日、周、月前复权K线
- 增量写入SQLite，支持断点续传
- 交易日精确判断
- 数据完整性自动补全
- 网络异常自动重试
- 批量写入优化性能
"""

import sqlite3
import pandas as pd
import baostock as bs
from datetime import datetime, date, time, timedelta
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
import logging
import time as time_module
import sys
import os
from functools import wraps
from typing import Optional, Callable

# ==================== 配置参数 ====================
CONFIG = {
    "SYMBOL": "601868",  # 股票代码
    "FULL_SYMBOL": "sh.601868",  # Baostock格式代码
    "DB_PATH": "china_energy_kline.db",  # SQLite数据库路径
    "LOG_FILE": "logs/kline_update.log",  # 日志文件路径
    "MAX_RETRIES": 3,  # 最大重试次数
    "RETRY_DELAY": 5,  # 重试初始延迟（秒）
    "BATCH_SIZE": 1000,  # 批量写入数据库的记录数
    "TRADING_START_HOUR": 9,  # 交易开始小时
    "TRADING_START_MINUTE": 0,  # 交易开始分钟（9:00开始预备）
    "TRADING_END_HOUR": 15,  # 交易结束小时
    "TRADING_END_MINUTE": 0,  # 交易结束分钟
    "IPO_DATE": "2021-09-28",  # 上市日期（YYYY-MM-DD）
    "REQUEST_TIMEOUT": 30,  # 网络请求超时（秒）
}

# 数据周期映射
FREQ_MAP = {
    "30min": "30",
    "daily": "d",
    "weekly": "w",
    "monthly": "m"
}

TABLE_MAP = {
    "30min": "kline_30min",
    "daily": "kline_daily",
    "weekly": "kline_weekly",
    "monthly": "kline_monthly"
}

# ==================== 初始化环境 ====================
# 创建日志目录
os.makedirs(os.path.dirname(CONFIG["LOG_FILE"]), exist_ok=True)

# 配置日志（按天轮转，保留7天）
from logging.handlers import TimedRotatingFileHandler

log_handler = TimedRotatingFileHandler(
    CONFIG["LOG_FILE"],
    when="midnight",
    interval=1,
    backupCount=7,
    encoding="utf-8"
)
log_handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))

console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))

logger = logging.getLogger("KlineCollector")
logger.setLevel(logging.INFO)
logger.addHandler(log_handler)
logger.addHandler(console_handler)


# ==================== 工具函数 ====================
def retry(max_retries: int = CONFIG["MAX_RETRIES"], delay: int = CONFIG["RETRY_DELAY"]):
    """装饰器：自动重试失败的函数（带指数退避）"""

    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            _delay = delay
            last_exception = None
            for attempt in range(1, max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    last_exception = e
                    logger.warning(f"{func.__name__} 第{attempt}次尝试失败: {e}")
                    if attempt == max_retries:
                        logger.error(f"{func.__name__} 达到最大重试次数，放弃")
                        raise
                    time_module.sleep(_delay)
                    _delay = min(_delay * 1.5, 30)  # 最大延迟30秒
            return None

        return wrapper

    return decorator


def baostock_login():
    """登录Baostock"""
    try:
        lg = bs.login()
        if lg.error_code != '0':
            logger.error(f"Baostock登录失败: {lg.error_msg}")
            return False
        logger.info("Baostock登录成功")
        return True
    except Exception as e:
        logger.error(f"Baostock登录异常: {e}")
        return False


def baostock_logout():
    """登出Baostock"""
    try:
        bs.logout()
        logger.info("Baostock登出成功")
    except Exception as e:
        logger.error(f"Baostock登出异常: {e}")


def is_trading_day(check_date: Optional[date] = None) -> bool:
    """精确判断是否为A股交易日（使用Baostock交易日历）"""
    if check_date is None:
        check_date = date.today()

    # 周末必定非交易日
    if check_date.weekday() >= 5:
        return False

    try:
        # 获取交易日历
        if not baostock_login():
            # 登录失败则降级为周末判断
            return check_date.weekday() < 5

        start_date = check_date.strftime("%Y-%m-%d")
        end_date = check_date.strftime("%Y-%m-%d")
        rs = bs.query_trade_dates(start_date=start_date, end_date=end_date)

        is_trading = False
        if rs.error_code == '0':
            data_list = []
            while rs.next():
                data_list.append(rs.get_row_data())
            if data_list:
                # 交易日历返回的日期格式为"YYYY-MM-DD"，is_trading_day为"1"表示是交易日
                is_trading = data_list[0][1] == '1'

        baostock_logout()
        return is_trading
    except Exception as e:
        logger.error(f"获取交易日历失败，降级为周末判断: {e}")
        return check_date.weekday() < 5


def is_trading_time() -> bool:
    """判断当前是否在A股交易时段内（9:00-11:30 或 13:00-15:00）"""
    now = datetime.now()
    current_time = now.time()

    morning_start = time(CONFIG["TRADING_START_HOUR"], CONFIG["TRADING_START_MINUTE"])
    morning_end = time(11, 30)
    afternoon_start = time(13, 0)
    afternoon_end = time(CONFIG["TRADING_END_HOUR"], CONFIG["TRADING_END_MINUTE"])

    return (morning_start <= current_time <= morning_end) or \
        (afternoon_start <= current_time <= afternoon_end)


# ==================== 数据库操作 ====================
def init_database():
    """初始化数据库表结构（若不存在则创建）"""
    conn = sqlite3.connect(CONFIG["DB_PATH"])
    cursor = conn.cursor()

    # 30分钟K线表（含time字段）
    cursor.execute('''
                   CREATE TABLE IF NOT EXISTS kline_30min
                   (
                       symbol
                       TEXT
                       NOT
                       NULL,
                       date
                       TEXT
                       NOT
                       NULL,
                       time
                       TEXT
                       NOT
                       NULL,
                       open
                       REAL,
                       high
                       REAL,
                       low
                       REAL,
                       close
                       REAL,
                       volume
                       REAL,
                       amount
                       REAL,
                       adjustflag
                       INTEGER
                       DEFAULT
                       2,
                       PRIMARY
                       KEY
                   (
                       symbol,
                       date,
                       time
                   )
                       )
                   ''')

    # 日/周/月线表（结构相同）
    for table in ["kline_daily", "kline_weekly", "kline_monthly"]:
        cursor.execute(f'''
            CREATE TABLE IF NOT EXISTS {table} (
                symbol TEXT NOT NULL,
                date TEXT NOT NULL,
                open REAL,
                high REAL,
                low REAL,
                close REAL,
                volume REAL,
                amount REAL,
                adjustflag INTEGER DEFAULT 2,
                PRIMARY KEY (symbol, date)
            )
        ''')

    conn.commit()
    conn.close()
    logger.info("数据库初始化完成")


def get_last_date(table_name: str) -> Optional[str]:
    """获取指定表中最新的数据日期"""
    conn = sqlite3.connect(CONFIG["DB_PATH"])
    cursor = conn.cursor()
    cursor.execute(
        f"SELECT MAX(date) FROM {table_name} WHERE symbol = ?",
        (CONFIG["SYMBOL"],)
    )
    result = cursor.fetchone()
    conn.close()
    return result[0] if result[0] else None


def get_last_datetime_30min() -> Optional[str]:
    """获取30分钟表中最新的数据日期和时间"""
    conn = sqlite3.connect(CONFIG["DB_PATH"])
    cursor = conn.cursor()
    cursor.execute(
        "SELECT MAX(date || ' ' || time) FROM kline_30min WHERE symbol = ?",
        (CONFIG["SYMBOL"],)
    )
    result = cursor.fetchone()
    conn.close()
    return result[0] if result[0] else None


def get_existing_dates(table_name: str) -> set:
    """获取表中已存在的所有日期（用于补全校验）"""
    conn = sqlite3.connect(CONFIG["DB_PATH"])
    cursor = conn.cursor()
    cursor.execute(
        f"SELECT DISTINCT date FROM {table_name} WHERE symbol = ?",
        (CONFIG["SYMBOL"],)
    )
    dates = {row[0] for row in cursor.fetchall()}
    conn.close()
    return dates


def save_to_sqlite(df: pd.DataFrame, table_name: str, freq: str) -> int:
    """批量增量保存数据到SQLite，使用INSERT OR IGNORE去重"""
    if df is None or df.empty:
        logger.info(f"{table_name} 无新数据")
        return 0

    conn = sqlite3.connect(CONFIG["DB_PATH"])
    cursor = conn.cursor()

    count = 0
    if freq == "30min":
        # 准备批量插入的数据
        data = []
        for _, row in df.iterrows():
            data.append((
                CONFIG["SYMBOL"],
                row.get('date', ''),
                row.get('time', ''),
                row.get('open', 0),
                row.get('high', 0),
                row.get('low', 0),
                row.get('close', 0),
                row.get('volume', 0),
                row.get('amount', 0),
                2
            ))
        # 批量执行
        cursor.executemany(f'''
            INSERT OR IGNORE INTO {table_name} 
            (symbol, date, time, open, high, low, close, volume, amount, adjustflag)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', data)
        count = cursor.rowcount
    else:
        data = []
        for _, row in df.iterrows():
            data.append((
                CONFIG["SYMBOL"],
                row.get('date', ''),
                row.get('open', 0),
                row.get('high', 0),
                row.get('low', 0),
                row.get('close', 0),
                row.get('volume', 0),
                row.get('amount', 0),
                2
            ))
        cursor.executemany(f'''
            INSERT OR IGNORE INTO {table_name} 
            (symbol, date, open, high, low, close, volume, amount, adjustflag)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', data)
        count = cursor.rowcount

    conn.commit()
    conn.close()
    logger.info(f"{table_name} 新增 {count} 条记录")
    return count


# ==================== 数据获取（Baostock） ====================
@retry()
def fetch_daily_data(start_date: str) -> Optional[pd.DataFrame]:
    """获取日线前复权数据"""
    if not baostock_login():
        return None

    try:
        rs = bs.query_history_k_data_plus(
            CONFIG["FULL_SYMBOL"],
            "date,open,high,low,close,volume,amount,adjustflag",
            start_date=start_date,
            end_date=datetime.now().strftime("%Y-%m-%d"),
            frequency="d",
            adjustflag="2"  # 2: 前复权
        )

        if rs.error_code != '0':
            logger.error(f"获取日线数据失败: {rs.error_msg}")
            return None

        data_list = []
        while rs.next():
            data_list.append(rs.get_row_data())

        df = pd.DataFrame(data_list, columns=rs.fields)
        if df.empty:
            return df

        # 转换数据类型
        numeric_cols = ['open', 'high', 'low', 'close', 'volume', 'amount']
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')

        return df
    except Exception as e:
        logger.error(f"获取日线数据异常: {e}")
        return None
    finally:
        baostock_logout()


@retry()
def fetch_weekly_data(start_date: str) -> Optional[pd.DataFrame]:
    """获取周线前复权数据"""
    if not baostock_login():
        return None

    try:
        rs = bs.query_history_k_data_plus(
            CONFIG["FULL_SYMBOL"],
            "date,open,high,low,close,volume,amount,adjustflag",
            start_date=start_date,
            end_date=datetime.now().strftime("%Y-%m-%d"),
            frequency="w",
            adjustflag="2"
        )

        if rs.error_code != '0':
            logger.error(f"获取周线数据失败: {rs.error_msg}")
            return None

        data_list = []
        while rs.next():
            data_list.append(rs.get_row_data())

        df = pd.DataFrame(data_list, columns=rs.fields)
        if df.empty:
            return df

        numeric_cols = ['open', 'high', 'low', 'close', 'volume', 'amount']
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')

        return df
    except Exception as e:
        logger.error(f"获取周线数据异常: {e}")
        return None
    finally:
        baostock_logout()


@retry()
def fetch_monthly_data(start_date: str) -> Optional[pd.DataFrame]:
    """获取月线前复权数据"""
    if not baostock_login():
        return None

    try:
        rs = bs.query_history_k_data_plus(
            CONFIG["FULL_SYMBOL"],
            "date,open,high,low,close,volume,amount,adjustflag",
            start_date=start_date,
            end_date=datetime.now().strftime("%Y-%m-%d"),
            frequency="m",
            adjustflag="2"
        )

        if rs.error_code != '0':
            logger.error(f"获取月线数据失败: {rs.error_msg}")
            return None

        data_list = []
        while rs.next():
            data_list.append(rs.get_row_data())

        df = pd.DataFrame(data_list, columns=rs.fields)
        if df.empty:
            return df

        numeric_cols = ['open', 'high', 'low', 'close', 'volume', 'amount']
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')

        return df
    except Exception as e:
        logger.error(f"获取月线数据异常: {e}")
        return None
    finally:
        baostock_logout()


@retry()
def fetch_30min_data(start_date: str) -> Optional[pd.DataFrame]:
    """获取30分钟前复权数据"""
    if not baostock_login():
        return None

    try:
        # 注意：Baostock的分钟线需要同时提供date和time字段
        rs = bs.query_history_k_data_plus(
            CONFIG["FULL_SYMBOL"],
            "date,time,open,high,low,close,volume,amount,adjustflag",
            start_date=start_date,
            end_date=datetime.now().strftime("%Y-%m-%d"),
            frequency="30",
            adjustflag="2"
        )

        if rs.error_code != '0':
            logger.error(f"获取30分钟数据失败: {rs.error_msg}")
            return None

        data_list = []
        while rs.next():
            data_list.append(rs.get_row_data())

        df = pd.DataFrame(data_list, columns=rs.fields)
        if df.empty:
            return df

        numeric_cols = ['open', 'high', 'low', 'close', 'volume', 'amount']
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce')

        return df
    except Exception as e:
        logger.error(f"获取30分钟数据异常: {e}")
        return None
    finally:
        baostock_logout()


# ==================== 增量更新核心逻辑 ====================
def update_all_kline():
    """增量更新所有周期的K线数据"""
    logger.info("=" * 60)
    logger.info("开始增量更新K线数据...")

    # 1. 日线
    last_daily = get_last_date("kline_daily")
    start_daily = last_daily if last_daily else CONFIG["IPO_DATE"]
    if last_daily:
        logger.info(f"日线上次更新到: {last_daily}")
    else:
        logger.info("日线首次全量获取")

    df_daily = fetch_daily_data(start_daily)
    if df_daily is not None:
        save_to_sqlite(df_daily, "kline_daily", "daily")

    # 2. 周线
    last_weekly = get_last_date("kline_weekly")
    start_weekly = last_weekly if last_weekly else CONFIG["IPO_DATE"]
    if last_weekly:
        logger.info(f"周线上次更新到: {last_weekly}")
    else:
        logger.info("周线首次全量获取")

    df_weekly = fetch_weekly_data(start_weekly)
    if df_weekly is not None:
        save_to_sqlite(df_weekly, "kline_weekly", "weekly")

    # 3. 月线
    last_monthly = get_last_date("kline_monthly")
    start_monthly = last_monthly if last_monthly else CONFIG["IPO_DATE"]
    if last_monthly:
        logger.info(f"月线上次更新到: {last_monthly}")
    else:
        logger.info("月线首次全量获取")

    df_monthly = fetch_monthly_data(start_monthly)
    if df_monthly is not None:
        save_to_sqlite(df_monthly, "kline_monthly", "monthly")

    # 4. 30分钟线
    last_30min = get_last_date("kline_30min")
    start_30min = last_30min if last_30min else CONFIG["IPO_DATE"]
    if last_30min:
        logger.info(f"30分钟线上次更新到: {last_30min}")
    else:
        logger.info("30分钟线首次全量获取")

    df_30min = fetch_30min_data(start_30min)
    if df_30min is not None:
        save_to_sqlite(df_30min, "kline_30min", "30min")

    logger.info("K线数据增量更新完成")

    # 数据完整性检查与补全
    check_and_fill_missing_dates()

    logger.info("=" * 60)


def check_and_fill_missing_dates():
    """检查日线数据是否存在缺失交易日，若有则补拉"""
    logger.info("开始检查数据完整性...")
    existing_dates = get_existing_dates("kline_daily")
    if not existing_dates:
        return

    try:
        if not baostock_login():
            return

        # 获取上市以来的所有交易日
        ipo_str = CONFIG["IPO_DATE"]
        today_str = datetime.now().strftime("%Y-%m-%d")
        rs = bs.query_trade_dates(start_date=ipo_str, end_date=today_str)

        trade_dates = []
        if rs.error_code == '0':
            while rs.next():
                row = rs.get_row_data()
                # row[0]是日期，row[1]是是否交易日（1表示是）
                if row[1] == '1':
                    trade_dates.append(row[0])

        baostock_logout()

        # 找出缺失的日期
        missing_dates = set(trade_dates) - existing_dates
        if not missing_dates:
            logger.info("数据完整，无缺失交易日")
            return

        logger.warning(f"发现 {len(missing_dates)} 个缺失交易日，开始补全...")

        # 补全缺失日期
        for date_str in sorted(missing_dates):
            logger.info(f"补全缺失日期: {date_str}")
            df = fetch_daily_data(date_str)
            if df is not None:
                # 只保留该日期的数据
                df = df[df['date'] == date_str]
                save_to_sqlite(df, "kline_daily", "daily")
            time_module.sleep(0.5)  # 避免请求过快

        logger.info("缺失数据补全完成")
    except Exception as e:
        logger.error(f"完整性检查失败: {e}")
        baostock_logout()


def initial_full_load():
    """首次运行：全量加载所有历史数据"""
    logger.info("执行首次全量数据加载...")
    update_all_kline()
    logger.info("首次全量数据加载完成")


# ==================== 调度任务 ====================
def conditional_update_job():
    """带条件判断的更新任务：仅在交易日交易时段执行"""
    if is_trading_day() and is_trading_time():
        logger.info("当前为交易日交易时间，执行数据更新")
        update_all_kline()
    else:
        logger.info("非交易日或非交易时间，跳过更新")


def start_scheduler():
    """启动定时调度器（每30分钟检查一次）"""
    scheduler = BackgroundScheduler()

    # 使用IntervalTrigger，每30分钟触发一次，内部判断是否执行
    scheduler.add_job(
        conditional_update_job,
        IntervalTrigger(minutes=30),
        id='kline_conditional_update',
        name='K线数据条件更新',
        replace_existing=True
    )

    # 每日凌晨做一次完整性检查
    scheduler.add_job(
        check_and_fill_missing_dates,
        CronTrigger(hour=2, minute=0),
        id='daily_integrity_check',
        name='每日数据完整性检查',
        replace_existing=True
    )

    scheduler.start()
    logger.info("定时调度器已启动，每30分钟检查一次（仅在交易日交易时段执行更新）")
    return scheduler


# ==================== 主程序 ====================
def main():
    """主程序入口"""
    logger.info("中国能建K线数据采集系统启动 (Baostock版)")

    # 初始化数据库
    init_database()

    # 若数据库为空，执行首次全量加载
    last_daily = get_last_date("kline_daily")
    if last_daily is None:
        logger.info("检测到数据库为空，执行首次全量数据加载...")
        initial_full_load()
    else:
        # 启动前先更新一次最新数据
        logger.info("启动前执行一次数据同步...")
        conditional_update_job()

    # 启动调度器
    scheduler = start_scheduler()

    logger.info("系统已就绪，等待定时任务...")
    logger.info("按 Ctrl+C 退出程序")

    try:
        while True:
            time_module.sleep(60)
    except KeyboardInterrupt:
        logger.info("收到退出信号，正在关闭调度器...")
        scheduler.shutdown()
        logger.info("程序已安全退出")


if __name__ == "__main__":
    main()