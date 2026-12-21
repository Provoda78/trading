import asyncio
import logging
from datetime import datetime, timedelta
from pathlib import Path
import sys

import httpx
import numpy as np
import pandas as pd

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from Trading.strategy_manager.fit_HMM import HMMModelBundle, load_hmm_model
from Trading.strategy_manager.get_data import (
    clean_candles,
    load_candles,
    make_features,
)

TICKER = "SBER"
INTERVAL = "1h"
OBSERVATIONS_PER_BATCH = 100
LOOKBACK_DAYS = 30
POLL_INTERVAL_SECONDS = 60

logger = logging.getLogger(__name__)


async def fetch_closed_candles(
    ticker: str = TICKER,
    interval: str = INTERVAL,
    lookback_days: int = LOOKBACK_DAYS,
    now: datetime | None = None,
) -> pd.DataFrame:
    """Загрузить без кэша свежую историю и убрать ещё не закрытые свечи."""
    if lookback_days < 1:
        raise ValueError("lookback_days должен быть положительным")

    end = now or datetime.now()
    start = end - timedelta(days=lookback_days)
    candles = await asyncio.to_thread(
        load_candles,
        ticker,
        start.strftime("%Y-%m-%d"),
        end.strftime("%Y-%m-%d"),
        interval,
        False,
        False,
    )
    if candles.empty:
        raise ValueError(f"Биржа вернула пустой набор свечей для {ticker}")
    if "end" not in candles:
        raise ValueError("Ответ биржи не содержит время закрытия свечи в колонке end")

    end_times = pd.to_datetime(candles["end"])
    if end_times.isna().any():
        raise ValueError("Ответ биржи содержит пустые или некорректные значения end")
    cutoff = pd.Timestamp(end)
    if isinstance(end_times.dtype, pd.DatetimeTZDtype):
        timezone = end_times.dt.tz
        cutoff = (
            cutoff.tz_localize(timezone)
            if cutoff.tzinfo is None
            else cutoff.tz_convert(timezone)
        )
    elif cutoff.tzinfo is not None:
        cutoff = cutoff.tz_localize(None)
    candles = candles.loc[end_times <= cutoff].copy()
    if candles.empty:
        raise ValueError("В ответе биржи нет закрытых свечей")

    candles["datetime"] = pd.to_datetime(candles["datetime"])
    return (
        candles.drop_duplicates("datetime")
        .sort_values("datetime")
        .reset_index(drop=True)
    )


def load_model_bundle() -> HMMModelBundle:
    """Загрузить обученную модель и параметры её предобработки."""
    return load_hmm_model()


def prepare_observations(
    candles: pd.DataFrame,
    bundle: HMMModelBundle,
) -> pd.DataFrame:
    """Построить и масштабировать признаки так же, как при обучении.

    Возвращает DataFrame с временным индексом и колонками в порядке,
    ожидаемом моделью. Clipping намеренно не применяется.
    """
    cleaned = clean_candles(candles)
    if cleaned.empty:
        raise ValueError("После очистки не осталось свечей для расчёта признаков")

    features = make_features(
        cleaned,
        bundle.profile,
        **bundle.feature_params,
    )
    if features.empty:
        raise ValueError(
            "Недостаточно свечей для расчёта полного набора признаков"
        )

    missing_features = set(bundle.feature_columns) - set(features.columns)
    if missing_features:
        raise ValueError(
            f"Для модели не рассчитаны признаки: {sorted(missing_features)}"
        )

    features = features.loc[:, bundle.feature_columns]
    values = features.to_numpy(dtype=np.float64)
    if not np.isfinite(values).all():
        raise ValueError("Признаки содержат NaN или бесконечные значения")

    scaled = bundle.scaler.transform(features)
    if not np.isfinite(scaled).all():
        raise ValueError("Scaler вернул NaN или бесконечные значения")

    return pd.DataFrame(
        scaled,
        index=features.index,
        columns=bundle.feature_columns,
    )


async def load_initial_observations(
    bundle: HMMModelBundle,
    ticker: str = TICKER,
    interval: str = INTERVAL,
    lookback_days: int = LOOKBACK_DAYS,
    now: datetime | None = None,
) -> pd.DataFrame:
    """Загрузить последние 100 готовых строк признаков для первого блока."""
    candles = await fetch_closed_candles(
        ticker=ticker,
        interval=interval,
        lookback_days=lookback_days,
        now=now,
    )
    observations = prepare_observations(candles, bundle)
    if len(observations) < OBSERVATIONS_PER_BATCH:
        raise ValueError(
            f"Для первого блока нужно {OBSERVATIONS_PER_BATCH} наблюдений, "
            f"за период получено {len(observations)}"
        )
    return observations.tail(OBSERVATIONS_PER_BATCH).copy()


class ObservationBatchBuffer:
    """Собирать новые наблюдения в непересекающиеся блоки по 100 строк."""

    def __init__(self, initial_observations: pd.DataFrame) -> None:
        if len(initial_observations) != OBSERVATIONS_PER_BATCH:
            raise ValueError(
                f"Начальный блок должен содержать ровно "
                f"{OBSERVATIONS_PER_BATCH} наблюдений"
            )
        self._feature_columns = list(initial_observations.columns)
        self._validate_observations(initial_observations)
        self._last_processed_timestamp = initial_observations.index[-1]
        self._pending = initial_observations.iloc[:0].copy()

    def _validate_observations(self, observations: pd.DataFrame) -> None:
        if not isinstance(observations.index, pd.DatetimeIndex):
            raise ValueError("Индекс наблюдений должен быть DatetimeIndex")
        if not observations.index.is_monotonic_increasing:
            raise ValueError("Наблюдения должны быть отсортированы по времени")
        if observations.index.has_duplicates:
            raise ValueError("Во входных наблюдениях есть повторяющиеся временные метки")
        if list(observations.columns) != self._feature_columns:
            raise ValueError("Порядок признаков изменился между опросами")
        if not np.isfinite(observations.to_numpy(dtype=np.float64)).all():
            raise ValueError("Наблюдения содержат NaN или бесконечные значения")

    def add(self, observations: pd.DataFrame) -> list[pd.DataFrame]:
        """Добавить свежий снимок признаков и вернуть все готовые блоки.

        Снимок может содержать уже виденные строки; они не добавляются повторно.
        """
        self._validate_observations(observations)
        if observations.index.tz != self._last_processed_timestamp.tz:
            raise ValueError("Часовой пояс временных меток изменился между опросами")

        new_observations = observations.loc[
            observations.index > self._last_processed_timestamp
        ]
        combined = pd.concat([self._pending, new_observations]).sort_index()
        combined = combined.loc[~combined.index.duplicated(keep="last")]

        batches = []
        while len(combined) >= OBSERVATIONS_PER_BATCH:
            batch = combined.iloc[:OBSERVATIONS_PER_BATCH].copy()
            batches.append(batch)
            self._last_processed_timestamp = batch.index[-1]
            combined = combined.iloc[OBSERVATIONS_PER_BATCH:]

        self._pending = combined
        return batches


def decode_observation_batch(
    observations: pd.DataFrame,
    bundle: HMMModelBundle,
) -> pd.DataFrame:
    """Декодировать блок масштабированных признаков алгоритмом Витерби.

    Вход: ровно 100 строк из prepare_observations.
    Выход: DataFrame с тем же временным индексом и колонками
    model_state, state_rank, state_name.
    """
    if len(observations) != OBSERVATIONS_PER_BATCH:
        raise ValueError(
            f"Блок должен содержать ровно {OBSERVATIONS_PER_BATCH} наблюдений, "
            f"получено {len(observations)}"
        )
    if not isinstance(observations.index, pd.DatetimeIndex):
        raise ValueError("Индекс наблюдений должен быть DatetimeIndex")
    if not observations.index.is_monotonic_increasing:
        raise ValueError("Наблюдения должны быть отсортированы по времени")
    if observations.index.has_duplicates:
        raise ValueError("В блоке есть повторяющиеся временные метки")
    if list(observations.columns) != bundle.feature_columns:
        raise ValueError("Порядок признаков не совпадает с feature_columns модели")

    values = observations.to_numpy(dtype=np.float64)
    if not np.isfinite(values).all():
        raise ValueError("Наблюдения содержат NaN или бесконечные значения")

    states, log_probability = bundle.model.predict(values)
    states = np.asarray(states, dtype=int)
    n_states = bundle.model.n_states
    state_order = np.asarray(bundle.state_order, dtype=int)
    if states.shape != (OBSERVATIONS_PER_BATCH,) or np.any(
        (states < 0) | (states >= n_states)
    ):
        raise ValueError("Модель вернула некорректный путь скрытых состояний")
    if state_order.shape != (n_states,) or not np.array_equal(
        np.sort(state_order), np.arange(n_states)
    ):
        raise ValueError("state_order должен быть перестановкой номеров состояний")
    if len(bundle.state_names) != n_states:
        raise ValueError("Число названий состояний не совпадает с моделью")
    if not np.isfinite(log_probability):
        raise ValueError("Витерби вернул неконечную вероятность пути")

    model_to_rank = np.argsort(state_order)
    ranks = model_to_rank[states]
    names = np.asarray(bundle.state_names, dtype=object)[ranks]
    return pd.DataFrame(
        {
            "model_state": states,
            "state_rank": ranks,
            "state_name": names,
        },
        index=observations.index,
    )


def _is_retryable_http_error(error: httpx.HTTPError) -> bool:
    if isinstance(error, httpx.RequestError):
        return True
    return isinstance(error, httpx.HTTPStatusError) and (
        error.response.status_code == 429 or error.response.status_code >= 500
    )


def _log_decoded_batch(
    observations: pd.DataFrame,
    bundle: HMMModelBundle,
    description: str,
) -> None:
    decoded = decode_observation_batch(observations, bundle)
    logger.info(
        "%s: %s — %s\n%s",
        description,
        decoded.index[0],
        decoded.index[-1],
        decoded.to_string(),
    )


async def run_bot(
    ticker: str = TICKER,
    interval: str = INTERVAL,
    lookback_days: int = LOOKBACK_DAYS,
    poll_interval_seconds: int = POLL_INTERVAL_SECONDS,
) -> None:
    """Запустить обработку стартового и последующих блоков наблюдений."""
    if poll_interval_seconds < 1:
        raise ValueError("poll_interval_seconds должен быть положительным")

    bundle = load_model_bundle()
    while True:
        try:
            initial_observations = await load_initial_observations(
                bundle,
                ticker=ticker,
                interval=interval,
                lookback_days=lookback_days,
            )
        except httpx.HTTPError as error:
            if not _is_retryable_http_error(error):
                raise
            logger.warning(
                "Не удалось загрузить начальные данные (%s); повтор через %s с: %s",
                ticker,
                poll_interval_seconds,
                error,
            )
            await asyncio.sleep(poll_interval_seconds)
            continue
        break

    _log_decoded_batch(initial_observations, bundle, "Начальный блок")
    buffer = ObservationBatchBuffer(initial_observations)

    while True:
        await asyncio.sleep(poll_interval_seconds)
        try:
            candles = await fetch_closed_candles(
                ticker=ticker,
                interval=interval,
                lookback_days=lookback_days,
            )
        except httpx.HTTPError as error:
            if not _is_retryable_http_error(error):
                raise
            logger.warning(
                "Не удалось обновить свечи (%s); повтор через %s с: %s",
                ticker,
                poll_interval_seconds,
                error,
            )
            continue

        observations = prepare_observations(candles, bundle)
        for batch in buffer.add(observations):
            _log_decoded_batch(batch, bundle, "Новый блок")


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        asyncio.run(run_bot())
    except KeyboardInterrupt:
        logger.info("Бот остановлен пользователем")


if __name__ == "__main__":
    main()