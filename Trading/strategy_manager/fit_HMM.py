from dataclasses import dataclass
from pathlib import Path
import sys

from dataclasses import dataclass, field, replace
from datetime import datetime

import joblib
import numpy as np
import pandas as pd
from sklearn.preprocessing import StandardScaler

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from Trading.strategy_manager.HMM_new import GaussianHMM
from Trading.strategy_manager.get_data import (
    clean_candles,
    hour_profile,
    incomplete_days,
    make_features,
    sequences_to_arrays,
    split_sequences,
)

ARTIFACT_VERSION = 2
MODEL_PATH = Path(__file__).with_name("sber_hmm.joblib")
FEATURE_PARAMS = {"bb_n": 24, "n_fast": 12, "n_slow": 26}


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
    clip_bounds: dict = field(default_factory=dict)


@dataclass
class HMMTrainingResult:
    model: GaussianHMM
    history: list[float]
    data: PreparedHMMData

@dataclass
class ViterbiPath:
    states: np.ndarray
    log_probability: float
    
@dataclass
class HMMModelBundle:
    """Всё, что нужно боту, чтобы повторить обучающую предобработку и назвать состояния."""
 
    model: GaussianHMM
    scaler: StandardScaler                 # обучен на train, после клиппинга
    feature_columns: list[str]
    profile: pd.DataFrame                  # медианы по (режим, час), только по train
    state_order: np.ndarray                # state_order[r] = номер в модели у состояния с рангом r
    state_names: list[str]                 # названия по рангу r (0..k-1)
    clip_bounds: dict[str, tuple[float, float]] = field(default_factory=dict)
    # границы клиппинга в исходных единицах признака, применяются ДО scaler
    regime_start: str = "2025-01-27"
    feature_params: dict = field(default_factory=dict)   # bb_n, n_fast, n_slow
    state_summary: pd.DataFrame | None = None            # describe_states на train, для аудита
    meta: dict = field(default_factory=dict)             # тикер, интервал, периоды, метрики
 
 
def build_bundle(
    model: GaussianHMM,
    scaler: StandardScaler,
    feature_columns: list[str],
    profile: pd.DataFrame,
    state_order,
    state_names: list[str],
    clip_bounds: dict[str, tuple[float, float]] | None = None,
    regime_start: str = "2025-01-27",
    feature_params: dict | None = None,
    state_summary: pd.DataFrame | None = None,
    meta: dict | None = None,
) -> HMMModelBundle:
    """Собрать bundle и сразу проверить согласованность полей."""
    bundle = HMMModelBundle(
        model=model,
        scaler=scaler,
        feature_columns=list(feature_columns),
        profile=profile,
        state_order=np.asarray(state_order, dtype=int),
        state_names=list(state_names),
        clip_bounds={k: (float(lo), float(hi)) for k, (lo, hi) in (clip_bounds or {}).items()},
        regime_start=regime_start,
        feature_params=dict(feature_params or {}),
        state_summary=state_summary,
        meta=dict(meta or {}),
    )
    validate_bundle(bundle)
    return bundle
 
 
def validate_bundle(b: HMMModelBundle) -> None:
    k = b.model.n_states
    if sorted(b.state_order.tolist()) != list(range(k)):
        raise ValueError("state_order должен быть перестановкой номеров 0..n_states-1")
    if len(b.state_names) != k or not all(isinstance(s, str) and s.strip() for s in b.state_names):
        raise ValueError(f"Нужно ровно {k} непустых названий состояний")
    if len(set(b.state_names)) != k:
        raise ValueError("Названия состояний должны быть различными")
    if b.model.n_features != len(b.feature_columns):
        raise ValueError("Число признаков модели не совпадает с feature_columns")
    if len(set(b.feature_columns)) != len(b.feature_columns):
        raise ValueError("feature_columns содержит повторы")
    scaler_cols = getattr(b.scaler, "feature_names_in_", None)
    if scaler_cols is not None and list(scaler_cols) != list(b.feature_columns):
        raise ValueError("Порядок признаков не совпадает с тем, на котором обучен scaler")
    if getattr(b.scaler, "n_features_in_", len(b.feature_columns)) != len(b.feature_columns):
        raise ValueError("Scaler обучен на другом числе признаков")
    if not isinstance(b.profile, pd.DataFrame) or b.profile.index.nlevels != 2:
        raise ValueError("profile должен быть DataFrame с индексом (режим, час)")
    for col, (lo, hi) in b.clip_bounds.items():
        if col not in b.feature_columns:
            raise ValueError(f"clip_bounds: признака {col!r} нет в feature_columns")
        if not (np.isfinite(lo) and np.isfinite(hi) and lo < hi):
            raise ValueError(f"clip_bounds[{col!r}]: нужно конечное lo < hi")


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


def save_hmm_model(bundle: HMMModelBundle, path: Path = MODEL_PATH) -> None:
    """Сохранить модель и всё, что нужно для воспроизведения предобработки и названий."""
    validate_bundle(bundle)
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {
            "artifact_version": ARTIFACT_VERSION,
            "model": bundle.model,
            "scaler": bundle.scaler,
            "feature_columns": bundle.feature_columns,
            "profile": bundle.profile,
            "state_order": bundle.state_order,
            "state_names": bundle.state_names,
            "clip_bounds": bundle.clip_bounds,
            "regime_start": bundle.regime_start,
            "feature_params": bundle.feature_params,
            "state_summary": bundle.state_summary,
            "meta": {**bundle.meta, "saved_at": datetime.now().isoformat(timespec="seconds")},
        },
        path,
    )


def load_hmm_model(path: Path = MODEL_PATH) -> HMMModelBundle:
    """Загрузить артефакт. Файл старого формата не подходит: модель нужно переобучить."""
    saved = joblib.load(path)
    if not isinstance(saved, dict):
        raise ValueError(f"Файл модели имеет неверный формат: {path}")
    if saved.get("artifact_version") != ARTIFACT_VERSION:
        raise ValueError(
            f"Артефакт {path} старого формата (версия {saved.get('artifact_version')!r}, "
            f"нужна {ARTIFACT_VERSION}): переобучи модель и сохрани заново"
        )
    if not isinstance(saved.get("model"), GaussianHMM):
        raise ValueError(f"В файле нет модели GaussianHMM: {path}")
    if not isinstance(saved.get("scaler"), StandardScaler):
        raise ValueError(f"В файле нет StandardScaler: {path}")
 
    bundle = HMMModelBundle(
        model=saved["model"],
        scaler=saved["scaler"],
        feature_columns=list(saved["feature_columns"]),
        profile=saved["profile"],
        state_order=np.asarray(saved["state_order"], dtype=int),
        state_names=list(saved["state_names"]),
        clip_bounds=dict(saved["clip_bounds"]),
        regime_start=saved["regime_start"],
        feature_params=dict(saved["feature_params"]),
        state_summary=saved.get("state_summary"),
        meta=dict(saved.get("meta", {})),
    )
    validate_bundle(bundle)
    return bundle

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


if __name__ == "__main__":
    pass