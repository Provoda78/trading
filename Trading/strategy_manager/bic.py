import numpy as np
import pandas as pd
import sys
from pathlib import Path
from datetime import datetime

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from Trading.strategy_manager.fit_HMM import fit_hmm, prepare_hmm_data
from Trading.strategy_manager.get_data import (
    check_candles,
    load_candles_range,
)

RESULTS_DIR = Path(__file__).with_name("results")


def sequences_loglik(model, arrays):
    return sum(model.forward(x)[2] for x in arrays)    # forward возвращает (alpha, c, loglik)

def bic(model, arrays):
    n_states = model.n_states
    n_features = arrays[0].shape[1]
    n_params = (n_states - 1                                   # начальное распределение π
                + n_states * (n_states - 1)                    # матрица переходов A
                + n_states * n_features                        # средние
                + n_states * n_features * (n_features + 1) // 2)  # полные ковариации
    n_obs = sum(len(x) for x in arrays)                        # число баров во всех последовательностях
    return -2 * sequences_loglik(model, arrays) + n_params * np.log(n_obs)

def select_n_states(data, ks=(3, 4, 5), n_restarts=10, n_iter=300, tol=3e-2) -> pd.DataFrame:
    """Для каждого k(n-states): лучший из перезапусков; колонки k, BIC, loglik/бар на train и validation."""
    n_train = sum(len(x) for x in data.train_arrays)
    n_val = sum(len(x) for x in data.validation_arrays)
    rows, models = [], {}

    for k in ks:
        fits = []
        best_ll = -np.inf
        for seed in range(n_restarts): # n_restarts запусков
            res = fit_hmm(data, n_states=k, n_iter=n_iter, tol=tol, random_state=seed)
            history = res.history
            model = res.model #каждый со своим random_state
            if len(history) == n_iter:
                print(f"EM НЕ сошёлся за {n_iter}, последний прирост {abs(history[-1] - history[-2]):.4g}")
            else:
                print(f"EM сошёлся за {len(history)}")
            ll = sequences_loglik(model, data.train_arrays)
            if np.isfinite(ll):
                fits.append((ll, model))
                if ll > best_ll:
                    best_ll, best = ll, model
        
        models[k] = best
        rows.append({
            "k": k,
            "bic": bic(best, data.train_arrays),
            "train_ll_per_bar": best_ll / n_train,
            "val_ll_per_bar": sequences_loglik(best, data.validation_arrays) / n_val,
            "ll_spread": best_ll - min(ll for ll, _ in fits),   # разброс между запусками
        })
        
    return pd.DataFrame(rows).set_index("k"), models

def describe_states(
    model,
    scaler,
    feature_columns,
    arrays,
    order_by="log_range",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Вернуть сводку состояний и переставленную по ним матрицу переходов.

    Сводка содержит средние признаков в исходном масштабе, долю и число
    наблюдений в состояниях, а также ожидаемую длительность состояния.
    """
    n_states = model.n_states
    n_features = len(feature_columns)
    if n_states < 1:
        raise ValueError("У модели должно быть хотя бы одно состояние")
    if len(set(feature_columns)) != n_features:
        raise ValueError("feature_columns содержит повторяющиеся названия")
    if order_by not in feature_columns:
        raise ValueError(f"Признак сортировки {order_by!r} отсутствует в feature_columns")
    if not arrays:
        raise ValueError("Нужен хотя бы один массив наблюдений")

    means = np.asarray(model.means, dtype=float)
    if means.shape != (n_states, n_features):
        raise ValueError(
            f"Средние модели имеют форму {means.shape}; "
            f"ожидалась {(n_states, n_features)}"
        )
    if getattr(scaler, "n_features_in_", n_features) != n_features:
        raise ValueError("Scaler и модель имеют разное число признаков")
    scaler_columns = getattr(scaler, "feature_names_in_", None)
    if scaler_columns is not None and list(scaler_columns) != list(feature_columns):
        raise ValueError("Порядок признаков не совпадает с тем, на котором обучен scaler")
    if not np.isfinite(means).all():
        raise ValueError("Средние модели содержат NaN или бесконечные значения")

    original_means = scaler.inverse_transform(means)
    state_counts = np.zeros(n_states, dtype=np.int64)
    n_observations = 0
    for i, sequence in enumerate(arrays):
        sequence = np.asarray(sequence)
        if sequence.ndim != 2 or sequence.shape[1] != n_features:
            raise ValueError(
                f"Массив {i} должен иметь форму (n, {n_features}), "
                f"получена {sequence.shape}"
            )
        if len(sequence) == 0:
            raise ValueError(f"Массив {i} пуст")
        if not np.isfinite(sequence).all():
            raise ValueError(f"Массив {i} содержит NaN или бесконечные значения")

        states, _ = model.predict(sequence)
        states = np.asarray(states, dtype=int)
        if states.shape != (len(sequence),) or np.any(
            (states < 0) | (states >= n_states)
        ):
            raise ValueError(f"Модель вернула некорректные состояния для массива {i}")
        state_counts += np.bincount(states, minlength=n_states)
        n_observations += len(sequence)

    transition_matrix = np.asarray(model.A, dtype=float)
    if transition_matrix.shape != (n_states, n_states):
        raise ValueError("Матрица переходов имеет неверную форму")
    if not np.isfinite(transition_matrix).all():
        raise ValueError("Матрица переходов содержит NaN или бесконечные значения")

    stay_probabilities = np.diag(transition_matrix)
    if np.any((stay_probabilities < 0) | (stay_probabilities > 1)):
        raise ValueError("Диагональ матрицы переходов должна быть вероятностями [0, 1]")
    expected_durations = np.divide(
        1.0,
        1.0 - stay_probabilities,
        out=np.full(n_states, np.inf),
        where=stay_probabilities < 1,
    )

    order = np.argsort(original_means[:, feature_columns.index(order_by)])
    ordered_state_ids = order
    summary = pd.DataFrame(
        original_means[order],
        columns=feature_columns,
        index=pd.Index(ordered_state_ids, name="state"),
    )
    summary["n_bars"] = state_counts[order]
    summary["time_fraction"] = state_counts[order] / n_observations
    summary["expected_duration_bars"] = expected_durations[order]

    transition = pd.DataFrame(
        transition_matrix[np.ix_(order, order)],
        index=pd.Index(ordered_state_ids, name="from_state"),
        columns=pd.Index(ordered_state_ids, name="to_state"),
    )
    return summary, transition #сводка состояний, матрица переходов


def save_analysis_tables(
    model_selection: pd.DataFrame,
    summary: pd.DataFrame,
    transitions: pd.DataFrame,
    best_k: int,
    output_dir: Path = RESULTS_DIR,
) -> dict[str, Path]:
    """Сохранить BIC-результаты и описание состояний в отдельные CSV."""
    output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    tables = {
        "model_selection": model_selection,
        "state_summary": summary,
        "transition_matrix": transitions,
    }
    paths = {}
    for name, table in tables.items():
        path = output_dir / f"sber_k{best_k}_{name}_{timestamp}.csv"
        table.to_csv(path, encoding="utf-8-sig")
        paths[name] = path
    return paths


if __name__ == '__main__':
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
    feats = pd.concat(data.train_segments + data.validation_segments)
    print(feats.describe())
    if not data.validation_arrays:
        raise ValueError(
            "Не удалось сформировать validation-последовательности "
            "для расчёта val_ll_per_bar"
        )

    res, models = select_n_states(data, ks=(3, 4))
    print(res)
    
    best_k = res["bic"].idxmin()
    summary, transitions = describe_states(
        models[best_k],
        data.scaler,
        data.feature_columns,
        data.train_arrays,
        )
    print(summary)
    print(transitions)

    saved_paths = save_analysis_tables(res, summary, transitions, best_k)
    for path in saved_paths.values():
        print(f"Сохранено: {path}")