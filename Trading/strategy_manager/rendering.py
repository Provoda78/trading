from html import escape

import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots


_STATE_COLORS = (
    "#636EFA",
    "#EF553B",
    "#00CC96",
    "#AB63FA",
    "#FFA15A",
    "#19D3F3",
)


def render_market_states(
    candles: pd.DataFrame,
    decoded_states: pd.DataFrame,
    ticker: str = "",
    interval: str = "",
) -> go.Figure:
    """Построить свечной график с временной шкалой скрытых состояний."""
    required_candle_columns = {"datetime", "open", "high", "low", "close"}
    missing_candle_columns = required_candle_columns - set(candles.columns)
    if missing_candle_columns:
        raise ValueError(
            f"В свечах отсутствуют колонки: {sorted(missing_candle_columns)}"
        )
    required_state_columns = {"state_rank", "state_name"}
    missing_state_columns = required_state_columns - set(decoded_states.columns)
    if missing_state_columns:
        raise ValueError(
            f"В результатах декодирования отсутствуют колонки: "
            f"{sorted(missing_state_columns)}"
        )
    if decoded_states.empty:
        raise ValueError("Нельзя построить график без декодированных состояний")
    if not isinstance(decoded_states.index, pd.DatetimeIndex):
        raise ValueError("Индекс состояний должен быть DatetimeIndex")
    if not decoded_states.index.is_monotonic_increasing:
        raise ValueError("Состояния должны быть отсортированы по времени")
    if decoded_states.index.has_duplicates:
        raise ValueError("В состояниях есть повторяющиеся временные метки")
    if decoded_states["state_name"].isna().any():
        raise ValueError("Названия состояний не должны быть пустыми")

    ranks = pd.to_numeric(decoded_states["state_rank"], errors="coerce")
    if ranks.isna().any() or (ranks < 0).any() or (ranks % 1 != 0).any():
        raise ValueError("state_rank должен содержать неотрицательные целые числа")
    names = decoded_states["state_name"].astype(str)
    if names.str.strip().eq("").any():
        raise ValueError("Названия состояний не должны быть пустыми")
    if (
        decoded_states.assign(state_rank=ranks, state_name=names)
        .groupby("state_rank")["state_name"]
        .nunique()
        .gt(1)
        .any()
    ):
        raise ValueError("Одному рангу состояния соответствуют разные названия")

    candle_data = candles.loc[:, ["datetime", "open", "high", "low", "close"]].copy()
    candle_data["datetime"] = pd.to_datetime(candle_data["datetime"], errors="coerce")
    if candle_data["datetime"].isna().any():
        raise ValueError("Временные метки свечей содержат некорректные значения")
    if candle_data["datetime"].dt.tz is not None:
        if candle_data["datetime"].dt.tz != decoded_states.index.tz:
            raise ValueError("Часовые пояса свечей и состояний не совпадают")
    elif decoded_states.index.tz is not None:
        raise ValueError("Часовые пояса свечей и состояний не совпадают")
    if candle_data["datetime"].duplicated().any():
        raise ValueError("В свечах есть повторяющиеся временные метки")

    price_columns = ["open", "high", "low", "close"]
    prices = candle_data[price_columns].apply(pd.to_numeric, errors="coerce")
    if not np.isfinite(prices.to_numpy(dtype=np.float64)).all():
        raise ValueError("Цены свечей содержат NaN или бесконечные значения")
    candle_data[price_columns] = prices
    candle_data = candle_data.set_index("datetime")

    aligned_candles = candle_data.reindex(decoded_states.index)
    if aligned_candles[price_columns].isna().any().any():
        raise ValueError("Не для всех состояний найдены соответствующие свечи")

    state_ranks = ranks.astype(int).to_numpy()
    state_names = names.to_numpy()
    unique_ranks = sorted(set(state_ranks))
    colors = {
        rank: _STATE_COLORS[rank % len(_STATE_COLORS)] for rank in unique_ranks
    }

    times = decoded_states.index
    intervals = times.to_series().diff().dropna()
    interval_width = intervals.median() if not intervals.empty else pd.Timedelta(hours=1)
    final_time = times[-1] + interval_width

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        row_heights=[0.84, 0.16],
        vertical_spacing=0.025,
    )
    fig.add_trace(
        go.Candlestick(
            x=times,
            open=aligned_candles["open"],
            high=aligned_candles["high"],
            low=aligned_candles["low"],
            close=aligned_candles["close"],
            name="Свечи",
        ),
        row=1,
        col=1,
    )

    segment_starts = [0]
    for position in range(1, len(times)):
        if (
            state_ranks[position] != state_ranks[position - 1]
            or state_names[position] != state_names[position - 1]
        ):
            segment_starts.append(position)
    segment_starts.append(len(times))

    for segment_index in range(len(segment_starts) - 1):
        start = segment_starts[segment_index]
        stop = segment_starts[segment_index + 1]
        start_time = times[start]
        end_time = times[stop] if stop < len(times) else final_time
        rank = state_ranks[start]
        name = state_names[start]
        fig.add_trace(
            go.Scatter(
                x=[start_time, end_time],
                y=[0.5, 0.5],
                mode="lines",
                line={"color": colors[rank], "width": 10},
                name=name,
                showlegend=False,
                hovertemplate=f"{escape(name)}<extra></extra>",
            ),
            row=2,
            col=1,
        )
        midpoint = start_time + (end_time - start_time) / 2
        fig.add_annotation(
            x=midpoint,
            y=0.83,
            xref="x2",
            yref="y2",
            text=escape(name),
            showarrow=False,
            font={"color": colors[rank], "size": 11},
        )
        if segment_index:
            fig.add_shape(
                type="line",
                x0=start_time,
                x1=start_time,
                y0=0.1,
                y1=0.9,
                xref="x2",
                yref="y2",
                line={"color": "#A0A0A0", "width": 1},
            )

    title = "Состояния рынка"
    if ticker:
        title = f"{ticker} {interval} | {title}".strip()
    fig.update_layout(
        title=title,
        template="plotly_dark",
        height=800,
        xaxis_rangeslider_visible=False,
        yaxis_title="Цена",
        yaxis2={
            "range": [0, 1],
            "showticklabels": False,
            "showgrid": False,
            "zeroline": False,
            "title": "Состояние",
            "fixedrange": True,
        },
        margin={"b": 40},
    )
    fig.update_xaxes(rangeslider_visible=False)
    return fig