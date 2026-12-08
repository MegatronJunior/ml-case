import numpy as np
import pandas as pd
from scipy.stats import ks_2samp, mode
from sklearn import metrics
from sklearn.ensemble import RandomForestClassifier
from sklearn.feature_selection import SelectFromModel
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler


CLASSES = {
    0: "no_injected_fault",
    1: "competing_traffic",
    2: "noncongestion_loss",
    3: "rate_limit",
}


REDUNDANT_COLUMNS = [
    "idle_success_count",
    "recovery_success_count",
]


def preprocess(X_train, X_val, scale=True, drop_redundant=False, add_indicators=True):
    train = X_train.copy()
    val = X_val.copy()

    if drop_redundant:
        train = train.drop(columns=REDUNDANT_COLUMNS)
        val = val.drop(columns=REDUNDANT_COLUMNS)

    missing_columns = train.columns[train.isna().any()]

    train_indicators = pd.DataFrame(index=train.index)
    val_indicators = pd.DataFrame(index=val.index)

    if add_indicators:
        for col in missing_columns:
            name = col + "_is_NA"

            train_indicators[name] = np.where(train[col].isna(), 1, 0)

            val_indicators[name] = np.where(val[col].isna(), 1, 0)

    medians = train.median()

    if medians.isna().any():
        raise ValueError("Признак полностью отсутствует в Train")

    train = train.fillna(medians)
    val = val.fillna(medians)

    if scale:
        scaler = StandardScaler()

        train = pd.DataFrame(
            scaler.fit_transform(train), index=train.index, columns=train.columns
        )

        val = pd.DataFrame(scaler.transform(val), index=val.index, columns=val.columns)

    train = pd.concat([train, train_indicators], axis=1)
    val = pd.concat([val, val_indicators], axis=1)

    return train, val


def evaluate(y_true, y_pred):
    labels = list(CLASSES)
    names = list(CLASSES.values())

    precision, recall, f1, support = metrics.precision_recall_fscore_support(
        y_true, y_pred, labels=labels, zero_division=0
    )

    per_class = pd.DataFrame(
        {
            "precision": precision,
            "recall": recall,
            "f1": f1,
            "support": support,
        },
        index=names,
    )

    summary = {
        "accuracy": metrics.accuracy_score(y_true, y_pred),
        "precision_macro": precision.mean(),
        "recall_macro": recall.mean(),
        "f1_macro": f1.mean(),
    }

    confusion = pd.DataFrame(
        metrics.confusion_matrix(y_true, y_pred, labels=labels),
        index=names,
        columns=names,
    )

    confusion.index.name = "true"
    confusion.columns.name = "predicted"

    return summary, per_class, confusion


def predict_one(row):
    if row["idle_median_ms"] > 150 or row["recovery_median_ms"] > 150:
        return 1

    if row["loaded_success_count"] == 0:
        return 1

    if row["loaded_median_ms"] > 200 and row["download_goodput_mbps"] < 4.5:
        return 1

    if row["idle_std_ms"] > 50 or row["recovery_std_ms"] > 50:
        return 2

    if row["download_goodput_mbps"] < 6.5:
        return 3

    return 0


def baseline_predict(X):
    return X.apply(predict_one, axis=1)


def add_network_features(X, relative=True, variability=True):

    result = X.copy()

    def ratio(numerator, denominator):
        den = result[denominator].where(result[denominator] > 0)
        return (result[numerator] / den).replace([np.inf, -np.inf], np.nan)

    if relative:
        result["loaded_idle_ratio"] = ratio("loaded_median_ms", "idle_median_ms")
        result["recovery_idle_ratio"] = ratio("recovery_median_ms", "idle_median_ms")
        result["loaded_idle_p95_ratio"] = ratio("loaded_p95_ms", "idle_p95_ms")
    if variability:
        for phase in ["idle", "loaded", "recovery"]:
            result[phase + "_cv"] = ratio(phase + "_std_ms", phase + "_mean_ms")
    return result


def selected_data(X_fit, X_hold, y_fit, method, param, *, seed):
    drop_redundant = method in ("drop_redundant", "drop_both")
    add_indicators = method not in ("no_indicators", "drop_both")
    matrices = {
        scale: preprocess(
            X_fit,
            X_hold,
            scale=scale,
            drop_redundant=drop_redundant,
            add_indicators=add_indicators,
        )
        for scale in (True, False)
    }
    scaled, unscaled = matrices[True][0], matrices[False][0]
    columns = scaled.columns
    if method == "L1":
        estimator = LogisticRegression(
            solver="saga", l1_ratio=1.0, C=param, max_iter=10000, random_state=seed
        )
        selector = SelectFromModel(estimator, threshold=1e-8, norm_order=1)
        selector.fit(scaled, y_fit)
        columns = columns[selector.get_support()]
    elif method == "forest":
        estimator = RandomForestClassifier(
            n_estimators=200, random_state=seed, n_jobs=-1
        )
        selector = SelectFromModel(estimator, threshold=-np.inf, max_features=param)
        selector.fit(unscaled, y_fit)
        columns = columns[selector.get_support()]
    assert len(columns) > 0
    return {
        scale: (fit[columns], hold[columns]) for scale, (fit, hold) in matrices.items()
    }


def hard_vote(predictions):
    return mode(np.stack(predictions), axis=0, keepdims=False).mode


def score_holdout(y, predictions, scopes, groups, reference_f1):
    scores, per_class, confusions, sessions = [], [], [], []

    for model, pred in predictions.items():
        for scope, mask in scopes.items():
            summary, pc, cm = evaluate(y[mask], pred[mask])
            scores.append(
                {
                    "model": model,
                    "scope": scope,
                    "n": int(mask.sum()),
                    "macro_f1": summary["f1_macro"],
                    "accuracy": summary["accuracy"],
                    "delta_vs_test": summary["f1_macro"] - reference_f1[model],
                }
            )
            per_class.extend(
                pc.reset_index(names="class")
                .assign(model=model, scope=scope)
                .to_dict("records")
            )
            confusions.extend(
                cm.reset_index().assign(model=model, scope=scope).to_dict("records")
            )

        for session, indices in groups.groupby("session").indices.items():
            summary, _, _ = evaluate(y.iloc[indices], pred[indices])
            sessions.append(
                {
                    "model": model,
                    "session": session,
                    "variant": groups.iloc[indices[0]]["variant"],
                    "n": len(indices),
                    "macro_f1": summary["f1_macro"],
                }
            )

    return tuple(
        pd.DataFrame(rows) for rows in (scores, per_class, confusions, sessions)
    )


def feature_distribution_shift(X_train, y_train, X_hold, y_hold, scopes):
    rows = []

    for scope, mask in scopes.items():
        for label, name in CLASSES.items():
            train_class = X_train.loc[y_train.eq(label)]
            hold_class = X_hold.loc[mask & y_hold.eq(label)]

            for col in X_train:
                train_values = train_class[col].dropna()
                hold_values = hold_class[col].dropna()
                distance = (
                    ks_2samp(train_values, hold_values).statistic
                    if len(train_values) and len(hold_values)
                    else np.nan
                )
                rows.append(
                    {
                        "scope": scope,
                        "class": name,
                        "feature": col,
                        "train_median": train_values.median(),
                        "external_median": hold_values.median(),
                        "ks_distance": distance,
                    }
                )

    return pd.DataFrame(rows)
