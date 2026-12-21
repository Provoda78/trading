import numpy as np
import pandas as pd
import sys
from pathlib import Path
from datetime import datetime

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from Trading.strategy_manager.fit_HMM import fit_hmm, prepare_hmm_data, build_bundle, save_hmm_model
from Trading.strategy_manager.get_data import (
    load_candles_range
)

RESULTS_DIR = Path(__file__).with_name("results")
MODEL_PATH = Path(__file__).with_name("sber_hmm.joblib")
FEATURE_PARAMS = {"bb_n": 24, "n_fast": 12, "n_slow": 26}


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

#метрика выбора правильного названия состояния
def viterbi_agreement(
    model,
    arrays,
    state_order,
    burn_in: int = 10,
    uncertain: float = 0.6,
) -> dict:
    """Сравнить метки фильтра (argmax alpha_t) с итоговым Витерби.

    model       : GaussianHMM (нужны forward, predict, n_states, A)
    arrays      : список массивов наблюдений (n, n_features) в стандартизованном
                  масштабе: train_arrays или validation_arrays
    state_order : state_order[r] = номер в обученной модели у состояния с рангом r
                  (это summary["model_state"].to_numpy() из describe_states);
                  все метки в результате даны в НОВОЙ нумерации (по рангу)
    burn_in     : сколько первых баров каждого сегмента исключить из ВСЕХ метрик
                  (в начале сегмента фильтр опирается на startprob и шумит)
    uncertain   : порог max alpha, ниже которого бар считается неуверенным

    Возвращает словарь:
      n_bars, agreement, agreement_by_state, confusion (счётчики),
      confusion_row_share (доли по строкам), switches_per_100,
      mean_max_prob, share_uncertain
    """
    n_states = model.n_states
    state_order = np.asarray(state_order, dtype=int)
    if sorted(state_order.tolist()) != list(range(n_states)):
        raise ValueError("state_order должен быть перестановкой номеров 0..n_states-1")
    if burn_in < 0:
        raise ValueError("burn_in должен быть неотрицательным")
    if not arrays:
        raise ValueError("Нужен хотя бы один массив наблюдений")

    inv = np.argsort(state_order)  # номер в модели -> новый ранг

    filt_parts, vit_parts, pmax_parts = [], [], []
    switches_filter = switches_viterbi = n_transitions = 0

    for i, x in enumerate(arrays):
        x = np.asarray(x, dtype=float)
        alpha = model.forward(x)[0][:, state_order]
        if not np.isfinite(alpha).all():
            raise ValueError(
                f"Сегмент {i}: forward вернул NaN или inf "
                f"(скорее всего, плотности обнулились на выбросе)"
            )

        filt = alpha.argmax(axis=1)
        vit = inv[np.asarray(model.predict(x)[0], dtype=int)]

        # burn-in отбрасываем после расчёта: фильтр и Витерби считаются по всему сегменту
        filt, vit, alpha = filt[burn_in:], vit[burn_in:], alpha[burn_in:]
        if len(filt) == 0:
            continue

        filt_parts.append(filt)
        vit_parts.append(vit)
        pmax_parts.append(alpha.max(axis=1))
        # переключения считаем внутри сегмента: на стыке сегментов перехода нет
        switches_filter += np.count_nonzero(np.diff(filt))
        switches_viterbi += np.count_nonzero(np.diff(vit))
        n_transitions += len(filt) - 1

    if not filt_parts:
        raise ValueError("После burn_in не осталось ни одного бара")

    filt = np.concatenate(filt_parts)
    vit = np.concatenate(vit_parts)
    pmax = np.concatenate(pmax_parts)

    # строки: Витерби, столбцы: фильтр
    counts = np.bincount(vit * n_states + filt, minlength=n_states**2)
    counts = counts.reshape(n_states, n_states)
    row_sums = counts.sum(axis=1)
    row_share = np.divide(
        counts, row_sums[:, None],
        out=np.full(counts.shape, np.nan), where=row_sums[:, None] > 0,
    )
    labels = pd.RangeIndex(n_states, name="state")

    def per_100(n_switches):
        return float(100.0 * n_switches / n_transitions) if n_transitions else float("nan")

    return {
        "n_bars": int(len(filt)),
        "agreement": float(np.mean(filt == vit)),
        "agreement_by_state": pd.Series(np.diag(row_share), index=labels,
                                        name="agreement_by_viterbi_state"),
        "confusion": pd.DataFrame(counts, index=labels.rename("viterbi"),
                                  columns=labels.rename("filter")),
        "confusion_row_share": pd.DataFrame(row_share, index=labels.rename("viterbi"),
                                            columns=labels.rename("filter")),
        "switches_per_100": {
            "filter": per_100(switches_filter),
            "viterbi": per_100(switches_viterbi),
        },
        "mean_max_prob": float(pmax.mean()),
        "share_uncertain": float(np.mean(pmax < uncertain)),
    }

def save_best(candles, state_names, n_states=4, n_restarts=10, path=MODEL_PATH):
    
    data = prepare_hmm_data(candles)
    if not data.validation_arrays:
        raise ValueError(
            "Не удалось сформировать validation-последовательности "
            "для расчёта val_ll_per_bar"
        )
        
    res, models = select_n_states(data, ks=(3, 4), n_restarts=n_restarts)
    print(res)
        
    best_k = res["bic"].idxmin()
    model = models[best_k]
        
    summary, _ = describe_states(
        model,
        data.scaler,
        data.feature_columns,
        data.train_arrays,
        )
        
    state_order = summary.index.to_numpy()
    
    bundle = build_bundle(
        model=model, 
        scaler=data.scaler, 
        feature_columns=data.feature_columns,
        profile=data.profile,
        state_order=state_order,
        state_names=state_names,
        clip_bounds=data.clip_bounds,
        feature_params=FEATURE_PARAMS,
        state_summary=summary,
        meta={"ticker": "SBER", "interval": "1h",
              "train_start": str(data.train_segments[0].index[0]),
              "train_end": str(data.train_segments[-1].index[-1]),
              **{k: float(v) for k, v in res.loc[n_states].items()}},   # BIC и правдоподобие
    )
    save_hmm_model(bundle, path)
    print(f"Лучшая модель сохранена в {path}")
    return bundle

if __name__ ==  '__main__':
    candles = load_candles_range(
            ticker="SBER",
            start="2022-12-01",
            end="2026-12-01",
            interval="1h",
        )
    
    save_best(candles, ["спокойно выше средней", 
                           "затишье", 
                           "затяжное снижение", 
                           "короткий импульс вверх"])