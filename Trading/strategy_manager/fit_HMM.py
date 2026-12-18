from dataclasses import dataclass
from pathlib import Path
import sys

import joblib
import numpy as np
import pandas as pd
from sklearn.preprocessing import StandardScaler

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from Trading.strategy_manager.HMM_new import GaussianHMM
from Trading.strategy_manager.get_data import (
    check_candles,
    clean_candles,
    hour_profile,
    incomplete_days,
    load_candles_range,
    make_features,
    sequences_to_arrays,
    split_sequences,
)

MODEL_PATH = Path(__file__).with_name("sber_hmm.joblib")


@dataclass
class PreparedHMMData:
    train_arrays: list[np.ndarray]
    validation_arrays: list[np.ndarray]
    train_segments: list[pd.DataFrame]
    validation_segments: list[pd.DataFrame]
    scaler: StandardScaler
    feature_columns: list[str]
    bad_days: pd.DatetimeIndex
    profile: pd.DataFrame


@dataclass
class HMMTrainingResult:
    model: GaussianHMM
    history: list[float]
    data: PreparedHMMData


@dataclass
class HMMModelBundle:
    model: GaussianHMM
    scaler: StandardScaler
    feature_columns: list[str]
    profile: pd.DataFrame


@dataclass
class ViterbiPath:
    states: np.ndarray
    log_probability: float


def prepare_hmm_data(
    candles: pd.DataFrame,
    train_fraction: float = 0.7,
    min_sequence_length: int = 30,
) -> PreparedHMMData:
    """Очистить свечи, собрать признаки и подготовить train/validation сегменты."""
    if not 0 < train_fraction < 1:
        raise ValueError("train_fraction должен быть между 0 и 1")
    if min_sequence_length < 1:
        raise ValueError("min_sequence_length должен быть положительным")

    cleaned = clean_candles(candles)
    if len(cleaned) < 2:
        raise ValueError("Недостаточно свечей после очистки")

    split_index = int(len(cleaned) * train_fraction)
    if split_index == 0 or split_index == len(cleaned):
        raise ValueError("После разбиения train или validation окажется пустым")
    validation_start = cleaned["datetime"].iloc[split_index]

    profile = hour_profile(
        cleaned.set_index("datetime").iloc[:split_index]
    )
    features = make_features(cleaned, profile)
    bad_days = incomplete_days(cleaned)

    train_features = features.loc[features.index < validation_start]
    validation_features = features.loc[features.index >= validation_start]
    train_segments = split_sequences(
        train_features, bad_days, min_len=min_sequence_length
    )
    validation_segments = split_sequences(
        validation_features, bad_days, min_len=min_sequence_length
    )
    if not train_segments:
        raise ValueError(
            "После очистки не осталось train-последовательностей нужной длины"
        )

    feature_columns = list(features.columns)
    train_arrays, scaler = sequences_to_arrays(
        train_segments, feature_columns=feature_columns
    )
    if validation_segments:
        validation_arrays, _ = sequences_to_arrays(
            validation_segments,
            feature_columns=feature_columns,
            scaler=scaler,
        )
    else:
        validation_arrays = []

    return PreparedHMMData(
        train_arrays=train_arrays,
        validation_arrays=validation_arrays,
        train_segments=train_segments,
        validation_segments=validation_segments,
        scaler=scaler,
        feature_columns=feature_columns,
        bad_days=bad_days,
        profile=profile,
    )


def fit_hmm(
    data: PreparedHMMData,
    n_states: int = 4,
    n_iter: int = 300,
    tol: float = 1e-4,
    random_state: int = 42,
) -> HMMTrainingResult:
    """Обучить GaussianHMM на списке train-массивов."""
    if n_states < 1:
        raise ValueError("n_states должен быть положительным")
    if not data.train_arrays:
        raise ValueError("Нет train-массивов для обучения")

    n_features = data.train_arrays[0].shape[1]
    model = GaussianHMM(
        n_states=n_states,
        n_features=n_features,
        random_state=random_state,
    )
    history = model.fit(data.train_arrays, n_iter=n_iter, tol=tol)
    return HMMTrainingResult(model=model, history=history, data=data)


def save_hmm_model(
    bundle: HMMModelBundle,
    path: Path = MODEL_PATH,
) -> None:
    """Сохранить модель и параметры подготовки признаков."""
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {
            "model": bundle.model,
            "scaler": bundle.scaler,
            "feature_columns": bundle.feature_columns,
            "profile": bundle.profile,
        },
        path,
    )


def load_hmm_model(path: Path = MODEL_PATH) -> HMMModelBundle:
    """Загрузить сохранённую модель и параметры подготовки признаков."""
    saved = joblib.load(path)
    if not isinstance(saved, dict):
        raise ValueError(f"Файл модели имеет неверный формат: {path}")

    model = saved.get("model")
    scaler = saved.get("scaler")
    feature_columns = saved.get("feature_columns")
    profile = saved.get("profile")
    if (
        not isinstance(model, GaussianHMM)
        or not isinstance(scaler, StandardScaler)
        or not isinstance(feature_columns, list)
        or not all(isinstance(column, str) for column in feature_columns)
        or not isinstance(profile, pd.DataFrame)
    ):
        raise ValueError(f"Файл модели неполный или несовместимый: {path}")
    if model.n_features != len(feature_columns):
        raise ValueError(f"Число признаков модели не совпадает с файлом: {path}")

    return HMMModelBundle(
        model=model,
        scaler=scaler,
        feature_columns=feature_columns,
        profile=profile,
    )


def viterbi_decode(
    model: GaussianHMM,
    sequences: list[np.ndarray],
) -> list[ViterbiPath]:
    """Декодировать наблюдения и вернуть цепочку состояний для каждого сегмента."""
    paths = []
    for sequence in sequences:
        states, log_probability = model.decode(sequence)
        paths.append(ViterbiPath(
            states=states,
            log_probability=float(log_probability),
        ))
    return paths


def print_viterbi_paths(
    label: str,
    paths: list[ViterbiPath],
) -> None:
    """Вывести цепочки Витерби по сегментам."""
    for i, path in enumerate(paths):
        print(
            f"{label} Витерби[{i}] "
            f"(logprob={path.log_probability:.3f}): "
            f"{path.states.tolist()}"
        )


def load_HMM(force_retrain: bool = False) -> HMMModelBundle:
    if MODEL_PATH.is_file() and not force_retrain:
        bundle = load_hmm_model()
        print(f"Загружена сохранённая HMM-модель: {MODEL_PATH}")
        return bundle

    candles = load_candles_range(
        ticker="SBER",
        start="2022-12-01",
        end="2026-12-01",
        interval="1h",
    )
    quality = check_candles(candles)
    print(
        f"Свечей: {quality['rows']}; "
        f"дубликатов: {quality['duplicate_datetimes']}; "
        f"ошибок high/low: {quality['invalid_high_low']}; "
        f"неположительный volume: {quality['nonpositive_volume']}"
    )

    data = prepare_hmm_data(candles)
    result = fit_hmm(data, n_states=4)
    bundle = HMMModelBundle(
        model=result.model,
        scaler=data.scaler,
        feature_columns=data.feature_columns,
        profile=data.profile,
    )
    save_hmm_model(bundle)
    print(
        f"Обучено состояний: {result.model.n_states}; "
        f"train-последовательностей: {len(data.train_arrays)}; "
        f"наблюдений: {sum(map(len, data.train_arrays))}; "
        f"validation-последовательностей: {len(data.validation_arrays)}"
    )
    if result.history:
        print(f"Итоговый log-likelihood: {result.history[-1]:.3f}")

    train_paths = viterbi_decode(result.model, data.train_arrays)
    print_viterbi_paths("train", train_paths)
    if data.validation_arrays:
        validation_paths = viterbi_decode(
            result.model,
            data.validation_arrays,
        )
        print_viterbi_paths("validation", validation_paths)
    print(f"Модель сохранена: {MODEL_PATH}")
    return bundle


if __name__ == "__main__":
    load_HMM(force_retrain=False)