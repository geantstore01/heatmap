#!/usr/bin/env python3
"""
Heatmap temps reel du carnet d'ordres Binance BTCUSDT style Bookmap/ATAS.

Installation indicative:
    pip install finplot pandas numpy websockets PyQt6 pyqtgraph

Selon votre environnement Qt, remplacez PyQt6 par PyQt5 si finplot est installe
avec cette pile.
"""

from __future__ import annotations

import asyncio
import json
import math
import threading
import time
import traceback
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from urllib.error import URLError
from urllib.request import urlopen

import numpy as np
import pandas as pd
import websockets
import pyqtgraph as pg
from pyqtgraph.Qt import QtCore, QtGui, QtWidgets


SYMBOL = "BTCUSDT"
STREAM_SYMBOL = SYMBOL.lower()

DEPTH_WS_URL = f"wss://stream.binance.com:9443/ws/{STREAM_SYMBOL}@depth@100ms"
KLINE_WS_URL = f"wss://stream.binance.com:9443/ws/{STREAM_SYMBOL}@kline_1m"
AGG_TRADE_WS_URL = f"wss://stream.binance.com:9443/ws/{STREAM_SYMBOL}@aggTrade"
REST_BASE_URL = "https://api.binance.com"

PRICE_STEP_USD = 5.0
HEATMAP_PRICE_LEVELS = 180
MAX_CANDLES = 240
MAX_HEATMAP_ROWS = 240
MAX_TRADES = 5000
MAX_TRADE_BUBBLES = 900
SNAPSHOT_INTERVAL_SECONDS = 1.0
GUI_REFRESH_SECONDS = 0.35
RECONNECT_BASE_DELAY = 1.0
RECONNECT_MAX_DELAY = 30.0
BOOKMAP_THEME = {
    "bg": "#071115",
    "panel": "#16252b",
    "grid": "#27434c",
    "text": "#c9d6da",
    "muted": "#6f8991",
    "bid": "#35d27f",
    "ask": "#ff5b4f",
    "last": "#f0d04f",
}


def utc_now() -> pd.Timestamp:
    return pd.Timestamp(datetime.now(timezone.utc)).tz_convert(None)


def fetch_json(path: str, timeout: float = 10.0) -> Any:
    url = REST_BASE_URL + path
    with urlopen(url, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def floor_to_step(price: float, step: float) -> float:
    return math.floor(price / step) * step


def ceil_to_step(price: float, step: float) -> float:
    return math.ceil(price / step) * step


def build_price_columns(mid_price: float) -> list[float]:
    half = HEATMAP_PRICE_LEVELS // 2
    center = round(mid_price / PRICE_STEP_USD) * PRICE_STEP_USD
    start = center - half * PRICE_STEP_USD
    return [round(start + i * PRICE_STEP_USD, 8) for i in range(HEATMAP_PRICE_LEVELS)]


def empty_candles() -> pd.DataFrame:
    now = utc_now().floor("s")
    index = pd.DatetimeIndex([now - pd.Timedelta(minutes=1), now])
    return pd.DataFrame(
        [(1.0, 1.0, 1.0, 1.0, 0.0), (1.0, 1.0, 1.0, 1.0, 0.0)],
        index=index,
        columns=["open", "close", "high", "low", "volume"],
    )


def empty_heatmap() -> pd.DataFrame:
    now = utc_now().floor("s")
    index = pd.DatetimeIndex([now - pd.Timedelta(seconds=1), now])
    columns = [round(1.0 + i * PRICE_STEP_USD, 8) for i in range(2)]
    return pd.DataFrame(0.0, index=index, columns=columns)


def parse_depth_snapshot(data: dict[str, Any]) -> tuple[dict[float, float], dict[float, float], int]:
    bids = {float(price): float(qty) for price, qty in data["bids"] if float(qty) > 0.0}
    asks = {float(price): float(qty) for price, qty in data["asks"] if float(qty) > 0.0}
    return bids, asks, int(data["lastUpdateId"])


def parse_klines(data: list[list[Any]]) -> pd.DataFrame:
    rows = []
    index = []
    for candle in data:
        index.append(pd.to_datetime(int(candle[0]), unit="ms"))
        rows.append((float(candle[1]), float(candle[4]), float(candle[2]), float(candle[3]), float(candle[5])))
    return pd.DataFrame(rows, index=pd.DatetimeIndex(index), columns=["open", "close", "high", "low", "volume"])


@dataclass
class SharedMarketState:
    lock: threading.RLock = field(default_factory=threading.RLock)
    bids: dict[float, float] = field(default_factory=dict)
    asks: dict[float, float] = field(default_factory=dict)
    last_depth_update_id: int | None = None
    candles: pd.DataFrame = field(default_factory=empty_candles)
    heatmap: pd.DataFrame = field(default_factory=empty_heatmap)
    trades: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=MAX_TRADES))
    status: str = "Initialisation"
    last_error: str = ""
    price_columns: list[float] = field(default_factory=list)

    def set_status(self, status: str) -> None:
        with self.lock:
            self.status = status

    def set_error(self, message: str) -> None:
        with self.lock:
            self.last_error = message
            self.status = message

    def replace_orderbook(self, bids: dict[float, float], asks: dict[float, float], update_id: int) -> None:
        with self.lock:
            self.bids = bids
            self.asks = asks
            self.last_depth_update_id = update_id

    def apply_depth_event(self, event: dict[str, Any]) -> None:
        with self.lock:
            for price_s, qty_s in event["b"]:
                self._set_level(self.bids, float(price_s), float(qty_s))
            for price_s, qty_s in event["a"]:
                self._set_level(self.asks, float(price_s), float(qty_s))
            self.last_depth_update_id = int(event["u"])

    def update_candle_from_kline(self, event: dict[str, Any]) -> None:
        kline = event["k"]
        ts = pd.to_datetime(int(kline["t"]), unit="ms")
        row = {
            "open": float(kline["o"]),
            "close": float(kline["c"]),
            "high": float(kline["h"]),
            "low": float(kline["l"]),
            "volume": float(kline["v"]),
        }
        with self.lock:
            candles = self.candles.copy()
            candles.loc[ts, ["open", "close", "high", "low", "volume"]] = row
            candles = candles.sort_index().tail(MAX_CANDLES)
            self.candles = candles.astype(float)

    def add_agg_trade(self, event: dict[str, Any]) -> None:
        trade = {
            "time": pd.to_datetime(int(event["T"]), unit="ms"),
            "price": float(event["p"]),
            "qty": float(event["q"]),
            # Binance: m=True signifie que l'acheteur est maker, donc le trade agressif est vendeur.
            "side": "sell" if bool(event["m"]) else "buy",
        }
        with self.lock:
            self.trades.append(trade)

    def add_heatmap_snapshot(self) -> None:
        with self.lock:
            if not self.bids or not self.asks:
                return
            best_bid = max(self.bids)
            best_ask = min(self.asks)
            mid_price = (best_bid + best_ask) / 2.0
            if not self.price_columns:
                self.price_columns = build_price_columns(mid_price)
            columns = self.price_columns
            low = columns[0]
            high = columns[-1] + PRICE_STEP_USD
            volumes = dict.fromkeys(columns, 0.0)

            for book in (self.bids, self.asks):
                for price, qty in book.items():
                    if low <= price < high:
                        bucket = floor_to_step(price, PRICE_STEP_USD)
                        bucket = round(bucket, 8)
                        if bucket in volumes:
                            volumes[bucket] += qty

            row = pd.DataFrame([volumes], index=pd.DatetimeIndex([utc_now()]))
            heatmap = pd.concat([self.heatmap, row], axis=0)
            heatmap = heatmap.reindex(columns=columns, fill_value=0.0)
            heatmap = heatmap.fillna(0.0).tail(MAX_HEATMAP_ROWS)
            self.heatmap = heatmap.astype(float)
            if mid_price < low or mid_price >= high:
                self.status = (
                    f"Prix hors grille heatmap ({mid_price:.2f}); relancez avec "
                    "HEATMAP_PRICE_LEVELS ou PRICE_STEP_USD plus large"
                )

    def snapshot_for_plot(
        self,
    ) -> tuple[pd.DataFrame, pd.DataFrame, dict[float, float], dict[float, float], list[dict[str, Any]], str]:
        with self.lock:
            return (
                self.candles.copy(),
                self.heatmap.copy(),
                self.bids.copy(),
                self.asks.copy(),
                list(self.trades),
                self.status,
            )

    @staticmethod
    def _set_level(book: dict[float, float], price: float, qty: float) -> None:
        if qty == 0.0:
            book.pop(price, None)
        else:
            book[price] = qty


state = SharedMarketState()


async def fetch_depth_snapshot() -> tuple[dict[float, float], dict[float, float], int]:
    data = await asyncio.to_thread(fetch_json, f"/api/v3/depth?symbol={SYMBOL}&limit=5000")
    return parse_depth_snapshot(data)


async def bootstrap_candles() -> None:
    try:
        data = await asyncio.to_thread(fetch_json, f"/api/v3/klines?symbol={SYMBOL}&interval=1m&limit={MAX_CANDLES}")
        with state.lock:
            state.candles = parse_klines(data)
    except (URLError, TimeoutError, OSError, KeyError, ValueError) as exc:
        state.set_error(f"Historique kline indisponible: {exc}")


async def depth_stream_worker() -> None:
    delay = RECONNECT_BASE_DELAY
    while True:
        try:
            state.set_status("Connexion depth Binance")
            async with websockets.connect(DEPTH_WS_URL, ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
                buffer: list[dict[str, Any]] = []
                while len(buffer) < 5:
                    buffer.append(json.loads(await ws.recv()))

                bids, asks, snapshot_id = await fetch_depth_snapshot()
                state.replace_orderbook(bids, asks, snapshot_id)

                buffer = [event for event in buffer if int(event["u"]) > snapshot_id]
                if buffer and not (int(buffer[0]["U"]) <= snapshot_id + 1 <= int(buffer[0]["u"])):
                    raise RuntimeError("Desynchronisation initiale du carnet, nouveau snapshot requis")

                last_update_id = snapshot_id
                for event in buffer:
                    last_update_id = apply_checked_depth_event(event, last_update_id)

                state.set_status("Depth connecte")
                delay = RECONNECT_BASE_DELAY

                async for raw in ws:
                    event = json.loads(raw)
                    update_first = int(event["U"])
                    update_last = int(event["u"])
                    if update_last <= last_update_id:
                        continue
                    if update_first > last_update_id + 1:
                        raise RuntimeError(
                            f"Trou dans les deltas depth: U={update_first}, local={last_update_id}"
                        )
                    last_update_id = apply_checked_depth_event(event, last_update_id)
        except Exception as exc:
            state.set_error(f"Depth reconnecte apres erreur: {exc}")
            await asyncio.sleep(delay)
            delay = min(delay * 1.7, RECONNECT_MAX_DELAY)


def apply_checked_depth_event(event: dict[str, Any], previous_update_id: int) -> int:
    update_first = int(event["U"])
    update_last = int(event["u"])
    if update_last <= previous_update_id:
        return previous_update_id
    if not (update_first <= previous_update_id + 1 <= update_last):
        raise RuntimeError(f"Sequence depth invalide: U={update_first}, u={update_last}, local={previous_update_id}")
    state.apply_depth_event(event)
    return update_last


async def kline_stream_worker() -> None:
    delay = RECONNECT_BASE_DELAY
    while True:
        try:
            state.set_status("Connexion kline Binance")
            async with websockets.connect(KLINE_WS_URL, ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
                state.set_status("Kline connecte")
                delay = RECONNECT_BASE_DELAY
                async for raw in ws:
                    state.update_candle_from_kline(json.loads(raw))
        except Exception as exc:
            state.set_error(f"Kline reconnecte apres erreur: {exc}")
            await asyncio.sleep(delay)
            delay = min(delay * 1.7, RECONNECT_MAX_DELAY)


async def agg_trade_stream_worker() -> None:
    delay = RECONNECT_BASE_DELAY
    while True:
        try:
            state.set_status("Connexion trades Binance")
            async with websockets.connect(AGG_TRADE_WS_URL, ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
                state.set_status("Trades connecte")
                delay = RECONNECT_BASE_DELAY
                async for raw in ws:
                    state.add_agg_trade(json.loads(raw))
        except Exception as exc:
            state.set_error(f"Trades reconnecte apres erreur: {exc}")
            await asyncio.sleep(delay)
            delay = min(delay * 1.7, RECONNECT_MAX_DELAY)


async def heatmap_sampler_worker() -> None:
    while True:
        try:
            state.add_heatmap_snapshot()
        except Exception:
            state.set_error("Erreur sampling heatmap:\n" + traceback.format_exc(limit=3))
        await asyncio.sleep(SNAPSHOT_INTERVAL_SECONDS)


async def network_main() -> None:
    await bootstrap_candles()
    await asyncio.gather(
        depth_stream_worker(),
        kline_stream_worker(),
        agg_trade_stream_worker(),
        heatmap_sampler_worker(),
    )


def start_network_thread() -> threading.Thread:
    thread = threading.Thread(
        target=lambda: asyncio.run(network_main()),
        name="binance-websocket-thread",
        daemon=True,
    )
    thread.start()
    return thread


def bootstrap_initial_state() -> None:
    try:
        candle_data = fetch_json(f"/api/v3/klines?symbol={SYMBOL}&interval=1m&limit={MAX_CANDLES}")
        depth_data = fetch_json(f"/api/v3/depth?symbol={SYMBOL}&limit=5000")
        bids, asks, update_id = parse_depth_snapshot(depth_data)
        with state.lock:
            state.candles = parse_klines(candle_data)
            state.bids = bids
            state.asks = asks
            state.last_depth_update_id = update_id
            if bids and asks:
                state.price_columns = build_price_columns((max(bids) + min(asks)) / 2.0)
                boot_index = pd.date_range(
                    end=utc_now(),
                    periods=MAX_HEATMAP_ROWS,
                    freq=f"{int(SNAPSHOT_INTERVAL_SECONDS * 1000)}ms",
                )
                boot = np.zeros((MAX_HEATMAP_ROWS, len(state.price_columns)), dtype=float)
                boot[-1] = aggregate_depth_for_columns(bids, state.price_columns) + aggregate_depth_for_columns(
                    asks, state.price_columns
                )
                state.heatmap = pd.DataFrame(
                    boot,
                    index=boot_index,
                    columns=state.price_columns,
                )
        state.set_status("Snapshot initial charge")
    except Exception as exc:
        state.set_error(f"Demarrage sans snapshot initial: {exc}")


def sanitize_frame(df: pd.DataFrame) -> pd.DataFrame:
    clean = df.copy()
    clean.index = pd.DatetimeIndex(clean.index)
    clean = clean[~clean.index.duplicated(keep="last")]
    clean = clean.sort_index()
    return clean


def build_bookmap_lut() -> np.ndarray:
    colors = [
        (0.00, "#071115"),
        (0.18, "#071115"),
        (0.35, "#0b2e38"),
        (0.52, "#126783"),
        (0.68, "#1db7db"),
        (0.82, "#e4d84b"),
        (0.93, "#f0791f"),
        (1.00, "#ff2727"),
    ]
    cmap = pg.ColorMap(
        [pos for pos, _ in colors],
        [pg.mkColor(color) for _, color in colors],
    )
    return cmap.getLookupTable(0.0, 1.0, 256)


def aggregate_depth_for_columns(book: dict[float, float], columns: list[float]) -> np.ndarray:
    values = np.zeros(len(columns), dtype=float)
    if not columns:
        return values
    lookup = {price: i for i, price in enumerate(columns)}
    low = columns[0]
    high = columns[-1] + PRICE_STEP_USD
    for price, qty in book.items():
        if low <= price < high:
            bucket = round(floor_to_step(price, PRICE_STEP_USD), 8)
            index = lookup.get(bucket)
            if index is not None:
                values[index] += qty
    return values


class PriceAxisItem(pg.AxisItem):
    def tickStrings(self, values: list[float], scale: float, spacing: float) -> list[str]:
        return [f"{value:,.0f}" for value in values]


class HeatmapTimeAxisItem(pg.AxisItem):
    def __init__(self, orientation: str) -> None:
        super().__init__(orientation=orientation)
        self.index = pd.DatetimeIndex([])

    def set_index(self, index: pd.DatetimeIndex) -> None:
        self.index = index

    def tickStrings(self, values: list[float], scale: float, spacing: float) -> list[str]:
        if len(self.index) == 0:
            return ["" for _ in values]
        labels = []
        last = len(self.index) - 1
        for value in values:
            idx = int(round(value))
            if 0 <= idx <= last:
                labels.append(self.index[idx].strftime("%H:%M:%S"))
            else:
                labels.append("")
        return labels


class BookmapWindow(QtWidgets.QMainWindow):
    def __init__(self) -> None:
        super().__init__()
        self.setWindowTitle(f"{SYMBOL} Bookmap-style Orderflow Heatmap")
        self.resize(1720, 980)
        self.auto_follow = True
        self.paused = False
        self.heat_floor = 88
        self.heat_ceiling = 99
        self.heat_power = 1.8
        self.trade_floor = 70
        self.window_rows = min(180, MAX_HEATMAP_ROWS)
        self.price_span = 520.0
        self.current_heatmap = pd.DataFrame()
        self.current_columns: list[float] = []
        self.current_candles = pd.DataFrame()
        self.current_bids: dict[float, float] = {}
        self.current_asks: dict[float, float] = {}
        self.current_trades: list[dict[str, Any]] = []
        self._manual_view_change = False
        self.setStyleSheet(
            f"""
            QMainWindow {{ background: {BOOKMAP_THEME['bg']}; }}
            QWidget {{ background: {BOOKMAP_THEME['bg']}; color: {BOOKMAP_THEME['text']}; font-family: Segoe UI; }}
            QLabel#toolbar {{ background: {BOOKMAP_THEME['panel']}; color: {BOOKMAP_THEME['text']}; padding: 5px 9px; }}
            QToolButton {{ background: #20353d; color: {BOOKMAP_THEME['text']}; border: 1px solid #35525b; padding: 6px 10px; }}
            QToolButton:hover {{ background: #2c4a54; }}
            QToolButton:checked {{ background: #15516a; border-color: #23a7d7; }}
            QSlider::groove:horizontal {{ height: 4px; background: #29464f; }}
            QSlider::handle:horizontal {{ background: #1bb7ec; width: 13px; margin: -5px 0; }}
            QLabel#tab {{ background: #20353d; color: {BOOKMAP_THEME['text']}; padding: 7px 14px; border-bottom: 2px solid #18a6d8; }}
            QLabel#metric {{ background: #20353d; color: {BOOKMAP_THEME['text']}; padding: 5px 8px; }}
            QLabel#bid {{ background: #173a2b; color: {BOOKMAP_THEME['bid']}; padding: 5px 8px; }}
            QLabel#ask {{ background: #42211f; color: {BOOKMAP_THEME['ask']}; padding: 5px 8px; }}
            """
        )

        root = QtWidgets.QWidget()
        layout = QtWidgets.QVBoxLayout(root)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(0)
        layout.addWidget(self._build_toolbar())

        pg.setConfigOptions(antialias=False, foreground=BOOKMAP_THEME["text"], background=BOOKMAP_THEME["bg"])
        self.graphics = pg.GraphicsLayoutWidget()
        self.graphics.setBackground(BOOKMAP_THEME["bg"])
        layout.addWidget(self.graphics, 1)
        self.setCentralWidget(root)

        self.time_axis = HeatmapTimeAxisItem("bottom")
        self.volume_time_axis = HeatmapTimeAxisItem("bottom")
        self.price_axis = PriceAxisItem("right")
        self.depth_price_axis = PriceAxisItem("right")
        self.heat_plot = self.graphics.addPlot(
            row=0,
            col=0,
            axisItems={"bottom": self.time_axis, "right": self.price_axis},
        )
        self.depth_plot = self.graphics.addPlot(row=0, col=1, axisItems={"right": self.depth_price_axis})
        self.volume_plot = self.graphics.addPlot(row=1, col=0, axisItems={"bottom": self.volume_time_axis})
        self.graphics.ci.layout.setColumnStretchFactor(0, 9)
        self.graphics.ci.layout.setColumnStretchFactor(1, 1)
        self.graphics.ci.layout.setRowStretchFactor(0, 9)
        self.graphics.ci.layout.setRowStretchFactor(1, 1)

        self._style_plots()
        self.heat_image = pg.ImageItem(axisOrder="row-major")
        self.heat_image.setLookupTable(build_bookmap_lut())
        self.heat_plot.addItem(self.heat_image)

        self.price_curve = self.heat_plot.plot(pen=pg.mkPen("#ef4e3f", width=2))
        self.price_scatter = pg.ScatterPlotItem(size=9, pxMode=True)
        self.heat_plot.addItem(self.price_scatter)
        self.trade_bubbles = pg.ScatterPlotItem(pxMode=True)
        self.heat_plot.addItem(self.trade_bubbles)
        self.best_bid_line = pg.InfiniteLine(angle=0, pen=pg.mkPen(BOOKMAP_THEME["bid"], width=1, style=QtCore.Qt.PenStyle.DashLine))
        self.best_ask_line = pg.InfiniteLine(angle=0, pen=pg.mkPen(BOOKMAP_THEME["ask"], width=1, style=QtCore.Qt.PenStyle.DashLine))
        self.last_price_line = pg.InfiniteLine(angle=0, pen=pg.mkPen(BOOKMAP_THEME["last"], width=2))
        self.heat_plot.addItem(self.best_bid_line)
        self.heat_plot.addItem(self.best_ask_line)
        self.heat_plot.addItem(self.last_price_line)
        self.last_price_label = pg.TextItem("", anchor=(1, 0.5), color="#071115", fill=pg.mkBrush(240, 208, 79, 235))
        self.heat_plot.addItem(self.last_price_label, ignoreBounds=True)
        self.crosshair_x = pg.InfiniteLine(angle=90, movable=False, pen=pg.mkPen("#d8e5e8", width=1, style=QtCore.Qt.PenStyle.DotLine))
        self.crosshair_y = pg.InfiniteLine(angle=0, movable=False, pen=pg.mkPen("#d8e5e8", width=1, style=QtCore.Qt.PenStyle.DotLine))
        self.cursor_label = pg.TextItem("", anchor=(0, 1), color=BOOKMAP_THEME["text"], fill=pg.mkBrush(9, 20, 24, 230))
        self.heat_plot.addItem(self.crosshair_x, ignoreBounds=True)
        self.heat_plot.addItem(self.crosshair_y, ignoreBounds=True)
        self.heat_plot.addItem(self.cursor_label)
        self.heat_plot.scene().sigMouseMoved.connect(self._mouse_moved)
        self.heat_plot.getViewBox().sigRangeChangedManually.connect(self._view_changed_manually)

        self.depth_bid_curve = self.depth_plot.plot(fillLevel=0, brush=pg.mkBrush(53, 210, 127, 150), pen=pg.mkPen(BOOKMAP_THEME["bid"], width=1))
        self.depth_ask_curve = self.depth_plot.plot(fillLevel=0, brush=pg.mkBrush(255, 91, 79, 150), pen=pg.mkPen(BOOKMAP_THEME["ask"], width=1))
        self.volume_item: pg.BarGraphItem | None = None

        self.timer = QtCore.QTimer(self)
        self.timer.timeout.connect(self.refresh)
        self.timer.start(int(GUI_REFRESH_SECONDS * 1000))
        self._install_shortcuts()

    def _install_shortcuts(self) -> None:
        shortcuts = [
            ("+", self.zoom_time_in),
            ("-", self.zoom_time_out),
            ("Ctrl++", self.zoom_price_in),
            ("Ctrl+-", self.zoom_price_out),
            ("F", lambda: self.toggle_follow(not self.auto_follow)),
            ("Space", lambda: self.toggle_pause(not self.paused)),
            ("R", self.reset_view),
        ]
        for key, callback in shortcuts:
            action = QtGui.QAction(self)
            action.setShortcut(QtGui.QKeySequence(key))
            action.triggered.connect(callback)
            self.addAction(action)

    def _build_toolbar(self) -> QtWidgets.QWidget:
        bar = QtWidgets.QWidget()
        bar.setFixedHeight(78)
        layout = QtWidgets.QHBoxLayout(bar)
        layout.setContentsMargins(8, 6, 8, 6)
        layout.setSpacing(8)

        def tool(text: str, tip: str, callback: Any, checkable: bool = False, checked: bool = False) -> QtWidgets.QToolButton:
            button = QtWidgets.QToolButton()
            button.setText(text)
            button.setToolTip(tip)
            button.setCheckable(checkable)
            button.setChecked(checked)
            if checkable:
                button.clicked.connect(callback)
            else:
                button.clicked.connect(lambda _checked=False, cb=callback: cb())
            layout.addWidget(button)
            return button

        tab = QtWidgets.QLabel(f"{SYMBOL}.BINANCE")
        tab.setObjectName("tab")
        layout.addWidget(tab)

        tool("T+", "Zoom avant sur le temps", self.zoom_time_in)
        tool("T-", "Zoom arriere sur le temps", self.zoom_time_out)
        tool("P+", "Zoom avant sur le prix", self.zoom_price_in)
        tool("P-", "Zoom arriere sur le prix", self.zoom_price_out)
        tool("Reset", "Recentrer sur le prix et les dernieres secondes", self.reset_view)
        self.follow_button = tool("Follow", "Suivre automatiquement le flux live", self.toggle_follow, True, True)
        self.pause_button = tool("Pause", "Mettre le rafraichissement visuel en pause", self.toggle_pause, True, False)

        layout.addWidget(self._slider_block("Floor", 50, 96, self.heat_floor, self.set_heat_floor, "Filtre le bruit de fond"))
        layout.addWidget(self._slider_block("Ceil", 90, 100, self.heat_ceiling, self.set_heat_ceiling, "Seuil des niveaux les plus forts"))
        layout.addWidget(self._slider_block("Power", 10, 35, int(self.heat_power * 10), self.set_heat_power, "Compression des volumes ordinaires"))
        layout.addWidget(self._slider_block("Trades", 0, 95, self.trade_floor, self.set_trade_floor, "Filtre les petites bulles de volume execute"))

        layout.addStretch(1)

        self.status_label = QtWidgets.QLabel("Initialisation")
        self.status_label.setObjectName("metric")
        self.status_label.setMinimumWidth(420)
        layout.addWidget(self.status_label)

        self.bid_label = QtWidgets.QLabel("BID --")
        self.bid_label.setObjectName("bid")
        layout.addWidget(self.bid_label)

        self.ask_label = QtWidgets.QLabel("ASK --")
        self.ask_label.setObjectName("ask")
        layout.addWidget(self.ask_label)

        self.cursor_status = QtWidgets.QLabel("Price -- | Vol --")
        self.cursor_status.setObjectName("metric")
        self.cursor_status.setMinimumWidth(260)
        layout.addWidget(self.cursor_status)

        brand = QtWidgets.QLabel("ORDERFLOW PRO")
        brand.setObjectName("toolbar")
        brand.setStyleSheet("font-size: 16px; font-weight: 600; letter-spacing: 0px;")
        layout.addWidget(brand)
        return bar

    def _slider_block(
        self,
        title: str,
        minimum: int,
        maximum: int,
        value: int,
        callback: Any,
        tooltip: str,
    ) -> QtWidgets.QWidget:
        box = QtWidgets.QWidget()
        box.setToolTip(tooltip)
        inner = QtWidgets.QHBoxLayout(box)
        inner.setContentsMargins(0, 0, 0, 0)
        inner.setSpacing(4)
        label = QtWidgets.QLabel(title)
        label.setObjectName("toolbar")
        slider = QtWidgets.QSlider(QtCore.Qt.Orientation.Horizontal)
        slider.setRange(minimum, maximum)
        slider.setValue(value)
        slider.setFixedWidth(92)
        slider.valueChanged.connect(callback)
        inner.addWidget(label)
        inner.addWidget(slider)
        return box

    def _style_plots(self) -> None:
        for plot in (self.heat_plot, self.volume_plot, self.depth_plot):
            plot.setMenuEnabled(False)
            plot.hideButtons()
            plot.showGrid(x=True, y=True, alpha=0.22)
            plot.getViewBox().setBackgroundColor(BOOKMAP_THEME["bg"])
            plot.getViewBox().setMouseMode(pg.ViewBox.PanMode)
            for axis_name in ("left", "bottom", "right"):
                axis = plot.getAxis(axis_name)
                axis.setPen(pg.mkPen(BOOKMAP_THEME["grid"]))
                axis.setTextPen(pg.mkPen(BOOKMAP_THEME["text"]))
                axis.setStyle(
                    tickFont=QtGui.QFont("Consolas", 9),
                    autoExpandTextSpace=True,
                    tickTextOffset=7,
                )
        self.price_axis.setWidth(82)
        self.depth_price_axis.setWidth(72)

        self.heat_plot.hideAxis("left")
        self.heat_plot.showAxis("right")
        self.heat_plot.setLabel("right", "Price")
        self.heat_plot.setLabel("bottom", "Time")
        self.heat_plot.setClipToView(True)
        self.heat_plot.setMouseEnabled(x=True, y=True)

        self.depth_plot.hideAxis("left")
        self.depth_plot.showAxis("right")
        self.depth_plot.setLabel("top", "COB")
        self.depth_plot.setYLink(self.heat_plot)
        self.depth_plot.setMouseEnabled(x=False, y=True)

        self.volume_plot.setXLink(self.heat_plot)
        self.volume_plot.setMaximumHeight(145)
        self.volume_plot.hideAxis("left")
        self.volume_plot.showAxis("right")
        self.volume_plot.setLabel("right", "Volume")
        self.volume_plot.setMouseEnabled(x=True, y=False)

    def _view_changed_manually(self, *_args: Any) -> None:
        if self._manual_view_change:
            return
        self.auto_follow = False
        self.follow_button.setChecked(False)

    def toggle_follow(self, checked: bool) -> None:
        self.auto_follow = checked
        self.follow_button.setChecked(checked)
        if checked:
            self.reset_view()

    def toggle_pause(self, checked: bool) -> None:
        self.paused = checked
        self.pause_button.setChecked(checked)

    def set_heat_floor(self, value: int) -> None:
        self.heat_floor = min(value, self.heat_ceiling - 1)

    def set_heat_ceiling(self, value: int) -> None:
        self.heat_ceiling = max(value, self.heat_floor + 1)

    def set_heat_power(self, value: int) -> None:
        self.heat_power = max(1.0, value / 10.0)

    def set_trade_floor(self, value: int) -> None:
        self.trade_floor = value

    def zoom_time_in(self) -> None:
        self.window_rows = max(20, int(self.window_rows * 0.72))
        self.auto_follow = False
        self.follow_button.setChecked(False)
        self._apply_current_view()

    def zoom_time_out(self) -> None:
        self.window_rows = min(MAX_HEATMAP_ROWS, int(self.window_rows * 1.38))
        self.auto_follow = False
        self.follow_button.setChecked(False)
        self._apply_current_view()

    def zoom_price_in(self) -> None:
        self.price_span = max(60.0, self.price_span * 0.72)
        self.auto_follow = False
        self.follow_button.setChecked(False)
        self._apply_current_view()

    def zoom_price_out(self) -> None:
        self.price_span = min(PRICE_STEP_USD * HEATMAP_PRICE_LEVELS, self.price_span * 1.38)
        self.auto_follow = False
        self.follow_button.setChecked(False)
        self._apply_current_view()

    def reset_view(self) -> None:
        self.window_rows = min(180, MAX_HEATMAP_ROWS)
        self.price_span = 520.0
        self.auto_follow = True
        self.follow_button.setChecked(True)
        self._apply_current_view()

    def _apply_current_view(self) -> None:
        if self.current_heatmap.empty:
            return
        row_count = len(self.current_heatmap)
        x0 = max(0, row_count - self.window_rows)
        x1 = row_count
        last_price = self._last_price()
        if last_price is None and self.current_columns:
            last_price = (self.current_columns[0] + self.current_columns[-1]) / 2.0
        if last_price is None:
            return
        y0 = last_price - self.price_span / 2.0
        y1 = last_price + self.price_span / 2.0
        self._manual_view_change = True
        self.heat_plot.setXRange(x0, x1, padding=0)
        self.heat_plot.setYRange(y0, y1, padding=0)
        self._manual_view_change = False

    def _last_price(self) -> float | None:
        if self.current_candles.empty or "close" not in self.current_candles:
            return None
        return float(self.current_candles["close"].iloc[-1])

    def _mouse_moved(self, scene_pos: QtCore.QPointF) -> None:
        if not self.heat_plot.sceneBoundingRect().contains(scene_pos):
            return
        point = self.heat_plot.getViewBox().mapSceneToView(scene_pos)
        x = point.x()
        y = point.y()
        self.crosshair_x.setPos(x)
        self.crosshair_y.setPos(y)
        self.cursor_label.setPos(x, y)

        if self.current_heatmap.empty or not self.current_columns:
            return
        row = int(round(x))
        row = max(0, min(row, len(self.current_heatmap) - 1))
        bucket = round(floor_to_step(y, PRICE_STEP_USD), 8)
        heat_value = 0.0
        if bucket in self.current_heatmap.columns:
            heat_value = float(self.current_heatmap.iloc[row][bucket])
        bid_qty = self._book_qty_near(self.current_bids, bucket)
        ask_qty = self._book_qty_near(self.current_asks, bucket)
        buy_trades, sell_trades = self._trade_qty_near(row, bucket)
        stamp = self.current_heatmap.index[row].strftime("%H:%M:%S")
        text = (
            f"{stamp} | Price {y:,.2f} | Heat {heat_value:,.3f} | "
            f"Bid {bid_qty:,.3f} | Ask {ask_qty:,.3f} | "
            f"Buy {buy_trades:,.3f} | Sell {sell_trades:,.3f}"
        )
        self.cursor_status.setText(text)
        self.cursor_label.setText(f"{y:,.2f}\n{stamp}\nH {heat_value:,.2f}\nB {buy_trades:,.2f} / S {sell_trades:,.2f}")

    def _book_qty_near(self, book: dict[float, float], bucket: float) -> float:
        high = bucket + PRICE_STEP_USD
        return sum(qty for price, qty in book.items() if bucket <= price < high)

    def _trade_qty_near(self, row: int, bucket: float) -> tuple[float, float]:
        if self.current_heatmap.empty:
            return 0.0, 0.0
        start = self.current_heatmap.index[row]
        end = start + pd.Timedelta(seconds=SNAPSHOT_INTERVAL_SECONDS)
        high = bucket + PRICE_STEP_USD
        buy_qty = 0.0
        sell_qty = 0.0
        for trade in self.current_trades:
            if start <= trade["time"] < end and bucket <= trade["price"] < high:
                if trade["side"] == "buy":
                    buy_qty += trade["qty"]
                else:
                    sell_qty += trade["qty"]
        return buy_qty, sell_qty

    def _liquidity_image(self, raw_values: np.ndarray) -> np.ndarray:
        values = np.log1p(raw_values.astype(float, copy=True))
        finite = values[np.isfinite(values) & (values > 0.0)]
        if finite.size == 0:
            return np.zeros_like(values, dtype=float)

        floor = float(np.nanpercentile(finite, self.heat_floor))
        ceiling = float(np.nanpercentile(finite, self.heat_ceiling))
        if ceiling <= floor:
            ceiling = float(np.nanmax(finite))
        if ceiling <= floor:
            return np.zeros_like(values, dtype=float)

        normalized = (values - floor) / (ceiling - floor)
        normalized = np.clip(normalized, 0.0, 1.0)
        normalized = normalized**self.heat_power
        normalized[raw_values <= 0.0] = 0.0
        return normalized

    def refresh(self) -> None:
        if self.paused:
            return
        candles, heatmap, bids, asks, trades, status = state.snapshot_for_plot()
        candles = sanitize_frame(candles)
        heatmap = sanitize_frame(heatmap)
        if len(heatmap) < 2 or len(heatmap.columns) < 2:
            return
        self.current_heatmap = heatmap
        self.current_candles = candles
        self.current_bids = bids
        self.current_asks = asks
        self.current_trades = trades
        self.time_axis.set_index(pd.DatetimeIndex(heatmap.index))
        self.volume_time_axis.set_index(pd.DatetimeIndex(heatmap.index))

        columns = [float(price) for price in heatmap.columns]
        self.current_columns = columns
        low = columns[0]
        high = columns[-1] + PRICE_STEP_USD
        row_count = len(heatmap)
        raw_values = heatmap.to_numpy(dtype=float, copy=True)
        values = self._liquidity_image(raw_values)

        self.heat_image.setImage(values.T, autoLevels=False, levels=(0.0, 1.0))
        self.heat_image.setRect(QtCore.QRectF(0, low, row_count, high - low))
        if self.auto_follow:
            self._apply_current_view()

        self._refresh_price_overlay(candles, heatmap)
        self._refresh_trade_bubbles(trades, heatmap)
        self._refresh_depth(columns, bids, asks)
        self._refresh_volume(candles, heatmap)

        best_bid = max(bids) if bids else np.nan
        best_ask = min(asks) if asks else np.nan
        if np.isfinite(best_bid):
            self.best_bid_line.setPos(best_bid)
        if np.isfinite(best_ask):
            self.best_ask_line.setPos(best_ask)
        if len(candles):
            last_price = float(candles["close"].iloc[-1])
            self.last_price_line.setPos(last_price)
            view_range = self.heat_plot.getViewBox().viewRange()
            self.last_price_label.setText(f" {last_price:,.2f} ")
            self.last_price_label.setPos(view_range[0][1], last_price)
            self.bid_label.setText(f"BID {best_bid:,.2f}" if np.isfinite(best_bid) else "BID --")
            self.ask_label.setText(f"ASK {best_ask:,.2f}" if np.isfinite(best_ask) else "ASK --")
            spread = best_ask - best_bid if np.isfinite(best_bid) and np.isfinite(best_ask) else np.nan
            spread_text = f" | Spread {spread:.2f}" if np.isfinite(spread) else ""
            mode = "FOLLOW" if self.auto_follow else "MANUAL"
            self.status_label.setText(
                f"{status} | Last {last_price:,.2f}{spread_text} | "
                f"F{self.heat_floor}/C{self.heat_ceiling}/P{self.heat_power:.1f} | "
                f"Trades {len(trades)} | {mode}"
            )

    def _x_from_time(self, timestamps: pd.DatetimeIndex, heatmap_index: pd.DatetimeIndex) -> np.ndarray:
        if len(heatmap_index) == 0:
            return np.array([], dtype=float)
        heat_ns = heatmap_index.view("int64")
        ts_ns = timestamps.view("int64")
        pos = np.searchsorted(heat_ns, ts_ns, side="left").astype(float)
        return np.clip(pos, 0, max(0, len(heatmap_index) - 1))

    def _refresh_price_overlay(self, candles: pd.DataFrame, heatmap: pd.DataFrame) -> None:
        if candles.empty or "close" not in candles:
            return
        visible = candles[candles.index >= heatmap.index[0]]
        if visible.empty:
            visible = candles.tail(1)
        x = self._x_from_time(pd.DatetimeIndex(visible.index), pd.DatetimeIndex(heatmap.index))
        y = visible["close"].to_numpy(dtype=float, copy=True)
        self.price_curve.setData(x, y)

        colors = []
        spots = []
        closes = visible["close"].to_numpy(dtype=float, copy=True)
        opens = visible["open"].to_numpy(dtype=float, copy=True) if "open" in visible else closes
        for xi, yi, oi in zip(x[-80:], closes[-80:], opens[-80:]):
            up = yi >= oi
            colors.append(pg.mkBrush(58, 215, 128, 210) if up else pg.mkBrush(255, 86, 68, 210))
            spots.append({"pos": (xi, yi), "brush": colors[-1], "pen": pg.mkPen("#0c171b", width=1)})
        self.price_scatter.setData(spots)

    def _refresh_trade_bubbles(self, trades: list[dict[str, Any]], heatmap: pd.DataFrame) -> None:
        if not trades or heatmap.empty:
            self.trade_bubbles.setData([])
            return

        start = heatmap.index[0]
        end = heatmap.index[-1] + pd.Timedelta(seconds=SNAPSHOT_INTERVAL_SECONDS)
        visible = [trade for trade in trades if start <= trade["time"] <= end]
        if not visible:
            self.trade_bubbles.setData([])
            return

        if len(visible) > MAX_TRADE_BUBBLES:
            visible = visible[-MAX_TRADE_BUBBLES:]

        qty = np.array([trade["qty"] for trade in visible], dtype=float)
        threshold = float(np.nanpercentile(qty, self.trade_floor)) if len(qty) else 0.0
        visible = [trade for trade in visible if trade["qty"] >= threshold]
        if not visible:
            self.trade_bubbles.setData([])
            return

        qty = np.array([trade["qty"] for trade in visible], dtype=float)
        q_hi = max(float(np.nanpercentile(qty, 98)), float(np.nanmax(qty)), 1e-9)
        timestamps = pd.DatetimeIndex([trade["time"] for trade in visible])
        x = self._x_from_time(timestamps, pd.DatetimeIndex(heatmap.index))

        spots = []
        for xi, trade in zip(x, visible):
            strength = min(math.sqrt(trade["qty"] / q_hi), 1.0)
            size = 8.0 + 34.0 * strength
            if trade["side"] == "buy":
                brush = pg.mkBrush(53, 220, 127, 150)
                pen = pg.mkPen(155, 255, 195, 210, width=1)
            else:
                brush = pg.mkBrush(255, 92, 75, 150)
                pen = pg.mkPen(255, 175, 160, 210, width=1)
            spots.append(
                {
                    "pos": (float(xi), float(trade["price"])),
                    "size": size,
                    "brush": brush,
                    "pen": pen,
                    "data": trade,
                }
            )
        self.trade_bubbles.setData(spots)

    def _refresh_depth(self, columns: list[float], bids: dict[float, float], asks: dict[float, float]) -> None:
        bid_depth = aggregate_depth_for_columns(bids, columns)
        ask_depth = aggregate_depth_for_columns(asks, columns)
        max_depth = max(float(np.nanmax(bid_depth)) if len(bid_depth) else 0.0, float(np.nanmax(ask_depth)) if len(ask_depth) else 0.0, 1.0)
        y = np.array(columns, dtype=float)
        self.depth_bid_curve.setData(-(bid_depth / max_depth), y)
        self.depth_ask_curve.setData(ask_depth / max_depth, y)
        self.depth_plot.setXRange(-1.05, 1.05, padding=0)

    def _refresh_volume(self, candles: pd.DataFrame, heatmap: pd.DataFrame) -> None:
        if candles.empty or "volume" not in candles:
            return
        visible = candles[candles.index >= heatmap.index[0]]
        if visible.empty:
            return
        x = self._x_from_time(pd.DatetimeIndex(visible.index), pd.DatetimeIndex(heatmap.index))
        volume = visible["volume"].to_numpy(dtype=float, copy=True)
        opens = visible["open"].to_numpy(dtype=float, copy=True)
        closes = visible["close"].to_numpy(dtype=float, copy=True)
        brushes = [pg.mkBrush(53, 210, 127, 150) if c >= o else pg.mkBrush(255, 91, 79, 150) for o, c in zip(opens, closes)]
        if self.volume_item is not None:
            self.volume_plot.removeItem(self.volume_item)
        self.volume_item = pg.BarGraphItem(x=x, height=volume, width=0.7, y0=0, brushes=brushes, pen=None)
        self.volume_plot.addItem(self.volume_item)
        max_volume = float(np.nanmax(volume)) if len(volume) else 1.0
        self.volume_plot.setYRange(0, max(max_volume * 1.15, 1.0), padding=0)


def main() -> None:
    bootstrap_initial_state()
    start_network_thread()
    app = QtWidgets.QApplication.instance() or QtWidgets.QApplication([])
    app.setApplicationName(f"{SYMBOL} Bookmap-style Heatmap")
    window = BookmapWindow()
    window.show()
    app.exec()


if __name__ == "__main__":
    main()
