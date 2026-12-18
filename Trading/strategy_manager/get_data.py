import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import certifi
import pandas as pd
import numpy as np
from moexalgo import Ticker
from sklearn.preprocessing import StandardScaler

CACHE_DIR = Path("data")
MOEX_CA_CERT = Path(__file__).parent / "certs" / "russian_trusted_root_ca.pem"
EPS = 1e-6
REGIME_START = "2025-01-27"   # с этой даты есть утренняя сессия (бары 06:00–08:00)


def _fetch_candles(ticker: str, start: str, end: str, interval: str):
    ca_bundle = Path(os.environ.get("SSL_CERT_FILE", certifi.where()))
    previous_ca_file = os.environ.get("SSL_CERT_FILE")

    with NamedTemporaryFile(mode="w", encoding="ascii") as bundle:
        bundle.write(ca_bundle.read_text(encoding="ascii"))
        bundle.write("\n")
        bundle.write(MOEX_CA_CERT.read_text(encoding="ascii"))
        bundle.flush()

        os.environ["SSL_CERT_FILE"] = bundle.name
        try:
            return Ticker(ticker).candles(start=start, end=end, period=interval)
        finally:
            if previous_ca_file is None:
                os.environ.pop("SSL_CERT_FILE", None)
            else:
                os.environ["SSL_CERT_FILE"] = previous_ca_file


def load_candles(ticker: str, start: str, end: str,
                 interval: str = "1h", use_cache: bool = True, save_cache: bool = True) -> pd.DataFrame:
    CACHE_DIR.mkdir(exist_ok=True)
    cache_path = CACHE_DIR / f"{ticker}_{interval}_{start}_{end}.csv"

    if use_cache and cache_path.exists():
        return pd.read_csv(cache_path, parse_dates=["datetime"])

    data = _fetch_candles(ticker, start, end, interval)
    df = pd.DataFrame(data)
    if df.empty:
        raise ValueError(f"Пустой ответ для {ticker} за {start}..{end}")

    df = df.rename(columns={"begin": "datetime"})
    df["datetime"] = pd.to_datetime(df["datetime"])
    df = (df.drop_duplicates("datetime")
            .sort_values("datetime")
            .reset_index(drop=True))


    if save_cache:
        df.to_csv(cache_path, index=False)
        
    return df

def load_candles_range(ticker: str, start: str, end: str, interval: str = "1h",
                       chunk_months: int = 6, use_cache: bool = True,
                       drop_incomplete: bool = True) -> pd.DataFrame:
    """Свечи за любой период: грузит кусками (лимит API 10000 баров) и склеивает."""
    
    lo, hi = pd.Timestamp(start), pd.Timestamp(end)
    edges = [lo]
    while edges[-1] < hi:
        edges.append(min(edges[-1] + pd.DateOffset(months=chunk_months), hi))

    today = pd.Timestamp.today().normalize()
    parts = []
    for a, b in zip(edges[:-1], edges[1:]):
        closed = b < today # кэшируем только закрытые периоды
        part = load_candles(ticker, a.strftime("%Y-%m-%d"), b.strftime("%Y-%m-%d"),
                            interval, use_cache=use_cache and closed,
                            save_cache=closed)
        
        if len(part) >= 10000:
            raise ValueError(f"{a.date()}..{b.date()}: {len(part)} баров, "
                             f"упёрлись в лимит, уменьши chunk_months")
        parts.append(part)

    df = pd.concat(parts, ignore_index=True)
    df["end"] = pd.to_datetime(df["end"])
    df = (df.drop_duplicates("datetime")
            .sort_values("datetime")
            .reset_index(drop=True))
    
    if drop_incomplete: # бар, который ещё не закрыт
        df = df[df["end"] <= pd.Timestamp.now()].reset_index(drop=True)
    return df

def check_candles(df: pd.DataFrame) -> dict:
    """Вернуть сводку качества свечей, не изменяя исходный DataFrame.

    Большим считается внутридневной разрыв, превышающий типичный интервал
    между барами в тот же день в 1.5 раза; ночные и выходные перерывы
    намеренно не включаются.
    """
    required = {"datetime", "high", "low", "volume"}
    missing_columns = required - set(df.columns)
    if missing_columns:
        raise ValueError(f"В DataFrame отсутствуют колонки: {sorted(missing_columns)}")

    datetimes = pd.to_datetime(df["datetime"])
    if datetimes.isna().any():
        raise ValueError("Колонка datetime содержит пустые или некорректные даты")

    ordered = datetimes.drop_duplicates().sort_values().reset_index(drop=True)
    gaps = ordered.diff()
    same_day = ordered.dt.normalize().eq(ordered.dt.normalize().shift())
    typical_gap = gaps[same_day].median()
    large_gaps = []
    if pd.notna(typical_gap) and typical_gap > pd.Timedelta(0):
        gap_mask = same_day & gaps.gt(typical_gap * 1.5)
        large_gaps = [
            {
                "from": ordered.iloc[i - 1],
                "to": ordered.iloc[i],
                "duration": gaps.iloc[i],
            }
            for i in np.flatnonzero(gap_mask.to_numpy())
        ]

    return {
        "rows": len(df),
        "duplicate_datetimes": int(datetimes.duplicated().sum()),
        "invalid_high_low": int((df["high"] < df["low"]).sum()),
        "nonpositive_volume": int((df["volume"] <= 0).sum()),
        "missing_values": {
            column: int(count)
            for column, count in df.isna().sum().items()
            if count
        },
        "bars_by_hour": {
            int(hour): int(count)
            for hour, count in datetimes.dt.hour.value_counts().sort_index().items()
        },
        "typical_intraday_gap": typical_gap,
        "large_gaps": large_gaps,
    }
    
def _regime(index, regime_start=REGIME_START):
    return np.where(index >= pd.Timestamp(regime_start), "new", "old")

def hour_profile(d):
    d = d.loc[~d["is_auction"]]
    keys = [_regime(d.index), d.index.hour]
    log_range = np.log(np.log(d["high"] / d["low"]) + EPS)
    return pd.DataFrame({"med_log_range": log_range.groupby(keys).median(),
                         "med_volume": d["volume"].groupby(keys).median()})


def make_features(df: pd.DataFrame, profile: pd.DataFrame, bb_n: int = 24,
                  n_fast: int = 12, n_slow: int = 26) -> pd.DataFrame:
    d = df.set_index("datetime")
    ret = np.log(d["close"] / d["close"].shift(1))   # ret считаем ДО удаления аукционов
    d = d.loc[~d["is_auction"]]   
    hour = d.index.hour
    f = pd.DataFrame(index=d.index)

    f["ret"] = ret.loc[d.index]
     
    log_range = np.log(np.log(d["high"] / d["low"]) + EPS)
    
    key = pd.MultiIndex.from_arrays([_regime(d.index), d.index.hour])
    med_lr = profile["med_log_range"].reindex(key).to_numpy()
    med_v = profile["med_volume"].reindex(key).to_numpy()
    f["log_range"] = log_range - med_lr
    
    sma = d["close"].rolling(bb_n).mean()
    std = d["close"].rolling(bb_n).std()
    f["bb_z"] = (d["close"] - sma) / std

    vol_norm = d["volume"] / med_v
    ema_f = vol_norm.ewm(span=n_fast, adjust=False, min_periods=n_fast).mean()
    ema_s = vol_norm.ewm(span=n_slow, adjust=False, min_periods=n_slow).mean()
    f["vol_osc"] = np.log(ema_f / ema_s)

    return f.replace([np.inf, -np.inf], np.nan).dropna()

def clean_candles(df: pd.DataFrame) -> pd.DataFrame:
    """Убрать выходные и пометить бары аукциона. Бары аукциона НЕ удаляем:
    ret первого обычного бара дня считается от цены аукциона."""
    required = {"datetime", "high", "low"}
    missing_columns = required - set(df.columns)
    if missing_columns:
        raise ValueError(f"В DataFrame отсутствуют колонки: {sorted(missing_columns)}")

    result = df.copy()
    result["datetime"] = pd.to_datetime(result["datetime"])
    if result["datetime"].isna().any():
        raise ValueError("Колонка datetime содержит пустые или некорректные даты")

    result = result.loc[result["datetime"].dt.dayofweek < 5].copy()
    result = result.sort_values("datetime", kind="stable")
    first_bar = result.groupby(
        result["datetime"].dt.normalize(), sort=False
    ).cumcount().eq(0)
    result["is_auction"] = first_bar & result["high"].eq(result["low"])
    return result.reset_index(drop=True)

def incomplete_days(df: pd.DataFrame, tol: int = 1,
                    regime_start: str = REGIME_START, share: float = 0.9) -> pd.DatetimeIndex:
    """Даты, где не хватает больше tol баров относительно типичного набора часов режима."""
    required = {"datetime", "is_auction"}
    missing_columns = required - set(df.columns)
    if missing_columns:
        raise ValueError(f"В DataFrame отсутствуют колонки: {sorted(missing_columns)}")
    if tol < 0:
        raise ValueError("tol должен быть неотрицательным")
    if not 0 < share <= 1:
        raise ValueError("share должен быть больше 0 и не больше 1")

    datetimes = pd.to_datetime(df["datetime"])
    if datetimes.isna().any():
        raise ValueError("Колонка datetime содержит пустые или некорректные даты")
    if df["is_auction"].isna().any():
        raise ValueError("Колонка is_auction содержит пустые значения")

    dates = datetimes.dt.normalize()
    all_days = pd.DatetimeIndex(dates.drop_duplicates()).sort_values()
    regular_mask = ~df["is_auction"].astype(bool)
    regular = pd.DataFrame({
        "date": dates.loc[regular_mask].to_numpy(),
        "hour": datetimes.loc[regular_mask].dt.hour.to_numpy(),
    })
    hours_by_day = regular.groupby("date")["hour"].agg(set).to_dict()
    regime_start_date = pd.Timestamp(regime_start).normalize()

    bad_days = []
    for is_new_regime in (False, True):
        regime_days = all_days[all_days >= regime_start_date] if is_new_regime else all_days[
            all_days < regime_start_date
        ]
        if regime_days.empty:
            continue

        hour_counts = {}
        for day in regime_days:
            for hour in hours_by_day.get(day, set()):
                hour_counts[hour] = hour_counts.get(hour, 0) + 1
        typical_hours = {
            hour
            for hour, count in hour_counts.items()
            if count / len(regime_days) >= share
        }

        bad_days.extend(
            day
            for day in regime_days
            if len(typical_hours - hours_by_day.get(day, set())) > tol
        )

    return pd.DatetimeIndex(bad_days)

def split_sequences(feats: pd.DataFrame, bad_days: pd.DatetimeIndex,
                    min_len: int = 30) -> list[pd.DataFrame]:
    """Разрезать признаки на куски вокруг плохих дней. Ночи и выходные остаются непрерывными."""
    if not isinstance(feats.index, pd.DatetimeIndex):
        raise ValueError("Индекс признаков должен быть DatetimeIndex")
    if min_len < 1:
        raise ValueError("min_len должен быть положительным")

    bad_days = pd.DatetimeIndex(pd.to_datetime(bad_days)).normalize().unique()
    bad_rows = feats.index.normalize().isin(bad_days)
    sequence_ids = np.cumsum(bad_rows)
    valid_feats = feats.loc[~bad_rows]
    valid_ids = sequence_ids[~bad_rows]

    return [
        sequence
        for _, sequence in valid_feats.groupby(valid_ids, sort=False)
        if len(sequence) >= min_len
    ]


def sequences_to_arrays(
    sequences: list[pd.DataFrame],
    feature_columns: list[str] | None = None,
    scaler: StandardScaler | None = None,
) -> tuple[list[np.ndarray], StandardScaler]:
    """Преобразовать сегменты признаков в массивы для GaussianHMM.fit.

    Если scaler не передан, он обучается на всех переданных строках — поэтому
    при подготовке validation/test нужно передавать scaler, обученный на train.
    Границы сегментов и порядок признаков сохраняются.
    """
    if not sequences:
        raise ValueError("Нужен хотя бы один сегмент")

    if feature_columns is None:
        feature_columns = list(sequences[0].columns)
    if not feature_columns:
        raise ValueError("Нужно указать хотя бы один признак")
    if len(set(feature_columns)) != len(feature_columns):
        raise ValueError("Список feature_columns содержит дубликаты")

    matrices = []
    for i, sequence in enumerate(sequences):
        if sequence.empty:
            raise ValueError(f"Сегмент {i} пуст")
        missing_columns = set(feature_columns) - set(sequence.columns)
        if missing_columns:
            raise ValueError(
                f"В сегменте {i} отсутствуют признаки: {sorted(missing_columns)}"
            )
        values = sequence.loc[:, feature_columns].to_numpy(dtype=np.float64)
        if not np.isfinite(values).all():
            raise ValueError(f"Сегмент {i} содержит NaN или бесконечные значения")
        matrices.append(values)

    if scaler is None:
        scaler = StandardScaler()
        scaler.fit(pd.DataFrame(
            np.concatenate(matrices, axis=0),
            columns=feature_columns,
        ))
    else:
        fitted_columns = getattr(scaler, "feature_names_in_", None)
        if fitted_columns is not None and list(fitted_columns) != feature_columns:
            raise ValueError("Порядок или названия признаков не совпадают с обученным scaler")
        n_features = getattr(scaler, "n_features_in_", None)
        if n_features is not None and n_features != len(feature_columns):
            raise ValueError(
                f"Scaler обучен на {n_features} признаках, "
                f"а передано {len(feature_columns)}"
            )

    return [
        scaler.transform(pd.DataFrame(values, columns=feature_columns))
        for values in matrices
    ], scaler


if __name__ == '__main__':
    df = load_candles_range("SBER", "2022-12-01", "2026-12-01")
    cleaned = clean_candles(df)
    train = cleaned.set_index("datetime")
    split = int(len(train) * 0.7)
    profile = hour_profile(train.iloc[:split])
    feats = make_features(cleaned, profile)

    print(profile)
    
    