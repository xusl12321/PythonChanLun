"""
交互式K线图表 - 支持动态切换周期
修复：过滤非交易日时间，分钟线隐藏非交易时段
"""

import sqlite3
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import dash
from dash import dcc, html, Input, Output, State
from datetime import datetime, time
import socket

# ==================== 数据加载与清洗 ====================
def clean_datetime_string(dt_str):
    """处理 '2021-09-28 20210928093500000' 等异常格式"""
    dt_str = str(dt_str).strip()
    parts = dt_str.split()
    if len(parts) == 2:
        date_part, time_part = parts
        if time_part.isdigit() and len(time_part) >= 14:
            clean_time = time_part[:14]
            try:
                dt = pd.to_datetime(clean_time, format='%Y%m%d%H%M%S')
                return dt
            except:
                pass
    return pd.to_datetime(dt_str, format='mixed', errors='coerce')


def load_kline_data(db_path, code, period):
    """从数据库加载K线数据，并可选地利用交易日历过滤"""
    period_map = {
        'daily': 'daily',
        'weekly': 'weekly',
        'monthly': 'monthly',
        '5min': '5min',
        '30min': '30min'
    }
    db_period = period_map.get(period, period)

    conn = sqlite3.connect(db_path)
    query = """
        SELECT date, open, high, low, close, volume
        FROM kline_data
        WHERE code = ? AND period = ?
        ORDER BY date
    """
    df = pd.read_sql_query(query, conn, params=(code, db_period))

    if df.empty:
        conn.close()
        return df

    # 尝试加载交易日历进行二次过滤（可选）
    try:
        cal_df = pd.read_sql_query("SELECT cal_date FROM trade_calendar WHERE is_trading_day='1'", conn)
        if not cal_df.empty:
            trading_days = set(pd.to_datetime(cal_df['cal_date']).dt.date)
            # 创建临时日期列用于过滤
            df['temp_date'] = pd.to_datetime(df['date'].apply(clean_datetime_string)).dt.date
            df = df[df['temp_date'].isin(trading_days)]
            df = df.drop('temp_date', axis=1)
    except Exception as e:
        # 如果 trade_calendar 表不存在或出错，则跳过过滤
        pass
    finally:
        conn.close()

    # 清洗日期列
    df['date'] = df['date'].apply(clean_datetime_string)
    df = df.dropna(subset=['date']).reset_index(drop=True)

    # 数值转换
    for col in ['open', 'high', 'low', 'close', 'volume']:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    df = df.sort_values('date').reset_index(drop=True)
    return df


def get_stock_name(db_path, code):
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    cursor.execute("SELECT name FROM stock_info WHERE code=?", (code,))
    row = cursor.fetchone()
    conn.close()
    return row[0] if row else code


def calculate_ma(df, windows=[5, 10, 20]):
    for w in windows:
        df[f'MA{w}'] = df['close'].rolling(window=w).mean()
    return df


# ==================== 图表生成（核心修改） ====================
def create_kline_figure(df, title, period, show_volume=True, ma_lines=[5, 10, 20]):
    """
    生成Plotly K线图，根据周期类型自动优化时间轴显示
    - 日/周/月线：x轴为category类型，只显示有数据的日期
    - 分钟线：使用rangebreaks隐藏非交易时段
    """
    if df.empty:
        fig = go.Figure()
        fig.update_layout(title="暂无数据")
        return fig

    df = calculate_ma(df, ma_lines)

    if show_volume:
        fig = make_subplots(
            rows=2, cols=1,
            shared_xaxes=True,
            vertical_spacing=0.03,
            row_heights=[0.7, 0.3],
            subplot_titles=(title, "成交量")
        )
    else:
        fig = make_subplots(rows=1, cols=1)
        fig.update_layout(title=title)

    # K线
    fig.add_trace(
        go.Candlestick(
            x=df['date'],
            open=df['open'],
            high=df['high'],
            low=df['low'],
            close=df['close'],
            name="K线",
            increasing_line_color='#ff4d4d',
            decreasing_line_color='#00cc66',
            hovertext=[f"日期: {d.strftime('%Y-%m-%d %H:%M') if 'min' in period else d.strftime('%Y-%m-%d')}<br>"
                       f"开: {o:.2f}<br>高: {h:.2f}<br>低: {l:.2f}<br>收: {c:.2f}"
                       for d, o, h, l, c in zip(df['date'], df['open'], df['high'], df['low'], df['close'])],
            hoverinfo='text'
        ),
        row=1, col=1
    )

    # 均线
    ma_colors = {5: 'blue', 10: 'orange', 20: 'purple', 60: 'brown', 120: 'gray'}
    for w in ma_lines:
        if f'MA{w}' in df.columns:
            fig.add_trace(
                go.Scatter(
                    x=df['date'],
                    y=df[f'MA{w}'],
                    name=f'MA{w}',
                    line=dict(color=ma_colors.get(w, 'gray'), width=1.5),
                    mode='lines',
                    hoverinfo='skip'
                ),
                row=1, col=1
            )

    # 成交量
    if show_volume:
        colors = ['#ff4d4d' if close >= open_ else '#00cc66'
                  for close, open_ in zip(df['close'], df['open'])]
        fig.add_trace(
            go.Bar(
                x=df['date'],
                y=df['volume'],
                name='成交量',
                marker_color=colors,
                opacity=0.6,
                hovertext=[f"成交量: {v:,.0f}" for v in df['volume']],
                hoverinfo='text'
            ),
            row=2, col=1
        )

    # ---------- 布局与轴设置 ----------
    fig.update_layout(
        title=dict(text=title, font=dict(size=20, family='Microsoft YaHei'), x=0.5),
        xaxis_rangeslider_visible=False,
        hovermode='x unified',
        template='plotly_dark',
        font=dict(family='Microsoft YaHei', size=12),
        height=800 if show_volume else 600,
        legend=dict(orientation='h', yanchor='bottom', y=1.02, xanchor='right', x=1),
        margin=dict(l=60, r=60, t=80, b=60)
    )

    # 根据周期类型设置 x 轴
    is_intraday = 'min' in period

    if is_intraday:
        # 分钟线：隐藏非交易时段（中午休市、收盘后至次日开盘前）
        fig.update_xaxes(
            rangebreaks=[
                dict(bounds=["11:30", "13:00"]),       # 中午休市
                dict(bounds=["15:00", "09:30"]),       # 收盘后至次日开盘
                dict(values=["sat", "sun"]),           # 周末
            ],
            showgrid=True,
            gridcolor='rgba(128,128,128,0.2)',
            row=1, col=1
        )
        if show_volume:
            fig.update_xaxes(
                rangebreaks=[
                    dict(bounds=["11:30", "13:00"]),
                    dict(bounds=["15:00", "09:30"]),
                    dict(values=["sat", "sun"]),
                ],
                showgrid=True,
                gridcolor='rgba(128,128,128,0.2)',
                row=2, col=1
            )
    else:
        # 日线及以上周期：强制使用 category 轴，只显示有数据的日期
        fig.update_xaxes(
            type='category',
            showgrid=True,
            gridcolor='rgba(128,128,128,0.2)',
            row=1, col=1
        )
        if show_volume:
            fig.update_xaxes(
                type='category',
                showgrid=True,
                gridcolor='rgba(128,128,128,0.2)',
                row=2, col=1
            )

    # y 轴设置
    fig.update_yaxes(title_text="价格", showgrid=True, gridcolor='rgba(128,128,128,0.2)', fixedrange=False, row=1, col=1)
    if show_volume:
        fig.update_yaxes(title_text="成交量", showgrid=False, fixedrange=False, row=2, col=1)

    return fig


# ==================== Dash 应用 ====================
def is_port_in_use(port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        return s.connect_ex(('127.0.0.1', port)) == 0


def find_available_port(start_port=8050, max_attempts=10):
    port = start_port
    for _ in range(max_attempts):
        if not is_port_in_use(port):
            return port
        port += 1
    raise RuntimeError(f"无法在 {start_port}-{start_port+max_attempts-1} 范围内找到可用端口")


app = dash.Dash(__name__)
DEFAULT_DB_PATH = "stock_data.db"
DEFAULT_CODE = "sh.601868"

app.layout = html.Div([
    html.H1("📈 交互式K线图 - 多周期切换（交易日优化版）", style={'textAlign': 'center', 'color': '#2c3e50'}),

    html.Div([
        html.Div([
            html.Label("股票代码 (Baostock格式):", style={'fontWeight': 'bold'}),
            dcc.Input(id='stock-code', type='text', value=DEFAULT_CODE,
                      style={'width': '150px', 'marginRight': '20px'}),

            html.Label("周期:", style={'fontWeight': 'bold', 'marginLeft': '20px'}),
            dcc.Dropdown(
                id='period-selector',
                options=[
                    {'label': '日线', 'value': 'daily'},
                    {'label': '周线', 'value': 'weekly'},
                    {'label': '月线', 'value': 'monthly'},
                    {'label': '5分钟', 'value': '5min'},
                    {'label': '30分钟', 'value': '30min'}
                ],
                value='weekly',
                clearable=False,
                style={'width': '150px', 'display': 'inline-block', 'marginLeft': '10px'}
            ),

            html.Label("均线周期:", style={'fontWeight': 'bold', 'marginLeft': '30px'}),
            dcc.Checklist(
                id='ma-selector',
                options=[
                    {'label': ' MA5', 'value': 5},
                    {'label': ' MA10', 'value': 10},
                    {'label': ' MA20', 'value': 20},
                    {'label': ' MA60', 'value': 60},
                    {'label': ' MA120', 'value': 120}
                ],
                value=[5, 10, 20],
                inline=True,
                style={'display': 'inline-block', 'marginLeft': '10px'}
            ),

            html.Button('更新图表', id='update-button', n_clicks=0,
                        style={'marginLeft': '30px', 'padding': '8px 20px', 'backgroundColor': '#007bff',
                               'color': 'white', 'border': 'none', 'borderRadius': '4px', 'cursor': 'pointer'})
        ], style={'display': 'flex', 'alignItems': 'center', 'justifyContent': 'center',
                  'padding': '20px', 'backgroundColor': '#ecf0f1', 'borderRadius': '8px', 'margin': '20px'})
    ]),

    dcc.Loading(
        id="loading",
        type="circle",
        children=dcc.Graph(id='kline-graph', config={'scrollZoom': True, 'displayModeBar': True})
    ),

    html.Div(id='stats-info', style={'textAlign': 'center', 'margin': '10px', 'fontSize': '14px', 'color': '#555'})
])


@app.callback(
    [Output('kline-graph', 'figure'),
     Output('stats-info', 'children')],
    [Input('update-button', 'n_clicks')],
    [State('stock-code', 'value'),
     State('period-selector', 'value'),
     State('ma-selector', 'value')]
)
def update_chart(n_clicks, code, period, ma_lines):
    db_path = DEFAULT_DB_PATH
    df = load_kline_data(db_path, code, period)

    if df.empty:
        fig = go.Figure()
        fig.update_layout(title=f"股票 {code} 在周期 {period} 下暂无数据，请先运行数据采集程序。",
                          template='plotly_dark')
        stats = f"⚠️ 未找到数据"
        return fig, stats

    stock_name = get_stock_name(db_path, code)
    period_names = {'daily': '日线', 'weekly': '周线', 'monthly': '月线', '5min': '5分钟', '30min': '30分钟'}
    period_display = period_names.get(period, period)
    title = f"{stock_name} ({code}) - {period_display}"

    fig = create_kline_figure(df, title, period, show_volume=True, ma_lines=ma_lines)

    latest = df.iloc[-1]
    date_str = latest['date'].strftime('%Y-%m-%d %H:%M') if 'min' in period else latest['date'].strftime('%Y-%m-%d')
    stats = (f"📊 数据量: {len(df)} 条 | 最新日期: {date_str} | "
             f"最新收盘: {latest['close']:.2f} | 期间最高: {df['high'].max():.2f} | "
             f"期间最低: {df['low'].min():.2f} | 平均成交量: {df['volume'].mean():.0f}")

    return fig, stats


if __name__ == '__main__':
    try:
        port = find_available_port(8050)
        print(f"启动 Dash 服务器...")
        print(f"请打开浏览器访问: http://127.0.0.1:{port}")
        if hasattr(app, 'run'):
            app.run(debug=True, host='127.0.0.1', port=port)
        else:
            app.run_server(debug=True, host='127.0.0.1', port=port)
    except KeyboardInterrupt:
        print("\n服务器已关闭")