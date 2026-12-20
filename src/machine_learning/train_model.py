"""Entrainement v2 des modeles Spark MLlib sur les features temporellement alignees.

Toutes les transformations (StringIndexer, OneHotEncoder, Imputer, StandardScaler)
sont ajustees EXCLUSIVEMENT sur Train (2012-10-01 -> 2013-09-30).
Sauvegarde dans models/spark_mllib_v2/ par defaut sans ecraser models/spark_mllib/.
"""
import argparse
import json
import shutil
import sys
import time
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]

NUMERIC_IMPUTED_COLS = [
    "lag_1",
    "lag_2",
    "lag_48",
    "lag_336",
    "rolling_mean_4",
    "rolling_mean_48",
    "household_past_mean_kwh",
]
IMPUTED_OUT_COLS = [f"{c}_imp" for c in NUMERIC_IMPUTED_COLS]
CALENDAR_NUM_COLS = [
    "hour_london",
    "slot_london",
    "day_of_week_london",
    "month_num",
    "is_weekend",
]
CAT_IN_COLS = ["tariff", "period_of_day"]
CAT_IDX_COLS = ["tariff_idx", "period_idx"]
CAT_OHE_COLS = ["tariff_ohe", "period_ohe"]

ASSEMBLED_INPUTS = IMPUTED_OUT_COLS + CALENDAR_NUM_COLS + CAT_OHE_COLS


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--feat-dir", default=r"data\interim\ml_features_v2")
    p.add_argument("--models-dir", default=r"models\spark_mllib_v2")
    p.add_argument("--data-version", default="silver_readings_v22_sample_250hh_v2_exact_ts")
    return p.parse_args()


def build_common_stages(features_col: str = "features", scale: bool = False) -> list:
    indexer = StringIndexer(inputCols=CAT_IN_COLS, outputCols=CAT_IDX_COLS, handleInvalid="keep")
    encoder = OneHotEncoder(inputCols=CAT_IDX_COLS, outputCols=CAT_OHE_COLS, handleInvalid="keep")
    imputer = Imputer(inputCols=NUMERIC_IMPUTED_COLS, outputCols=IMPUTED_OUT_COLS, strategy="median")
    assembler = VectorAssembler(
        inputCols=ASSEMBLED_INPUTS,
        outputCol="raw_features" if scale else features_col,
        handleInvalid="keep",
    )
    stages = [indexer, encoder, imputer, assembler]
    if scale:
        stages.append(StandardScaler(inputCol="raw_features", outputCol=features_col, withMean=True, withStd=True))
    return stages


def extract_feature_names(model_pipeline, df_sample) -> list[str]:
    transformed = model_pipeline.transform(df_sample.limit(5))
    vec_col = "raw_features" if "raw_features" in transformed.columns else "features"
    meta = transformed.schema[vec_col].metadata.get("ml_attr", {}).get("attrs", {})
    indexed = []
    for group in ("numeric", "binary", "nominal"):
        for item in meta.get(group, []):
            indexed.append((item["idx"], item["name"]))
    indexed.sort(key=lambda x: x[0])
    return [name for _, name in indexed]


def save_pipeline_clean(model, out_dir: Path) -> None:
    if out_dir.exists():
        shutil.rmtree(out_dir)
    model.write().overwrite().save(str(out_dir))


def main():
    args = parse_args()
    t_start = time.time()
    feat_dir = PROJECT_ROOT / args.feat_dir
    models_root = PROJECT_ROOT / args.models_dir
    models_root.mkdir(parents=True, exist_ok=True)

    spark = get_spark("ml-train-models-v2", driver_memory="4g", shuffle_partitions=8)
    train_df = spark.read.parquet((feat_dir / "train").as_uri()).filter(F.col("kwh").isNotNull()).cache()
    n_train = train_df.count()
    print(f"## Train v2 charge : {n_train} lignes")

    models_spec = {
        "linear_regression": {
            "scale": True,
            "estimator": LinearRegression(
                featuresCol="features",
                labelCol="kwh",
                predictionCol="prediction",
                maxIter=50,
                regParam=0.01,
                elasticNetParam=0.0,
            ),
            "params": {"maxIter": 50, "regParam": 0.01, "elasticNetParam": 0.0, "standardScaler": True},
        },
        "random_forest": {
            "scale": False,
            "estimator": RandomForestRegressor(
                featuresCol="features",
                labelCol="kwh",
                predictionCol="prediction",
                numTrees=30,
                maxDepth=8,
                maxBins=64,
                minInstancesPerNode=20,
                subsamplingRate=0.5,
                seed=42,
            ),
            "params": {"numTrees": 30, "maxDepth": 8, "maxBins": 64, "minInstancesPerNode": 20, "subsamplingRate": 0.5, "seed": 42},
        },
        "gbt": {
            "scale": False,
            "estimator": GBTRegressor(
                featuresCol="features",
                labelCol="kwh",
                predictionCol="prediction",
                maxIter=25,
                maxDepth=6,
                maxBins=64,
                stepSize=0.1,
                subsamplingRate=0.5,
                seed=42,
            ),
            "params": {"maxIter": 25, "maxDepth": 6, "maxBins": 64, "stepSize": 0.1, "subsamplingRate": 0.5, "seed": 42},
        },
    }

    training_info = {
        "version": "v2_exact_temporal_alignment",
        "experiment_name": "smart-energy-kwh-t30m",
        "trained_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "data_version": args.data_version,
        "train_rows": n_train,
        "periods": {
            "train": "2012-10-01 00:00:00 -> 2013-09-30 23:30:00",
            "validation": "2013-10-01 00:00:00 -> 2013-11-30 23:30:00",
            "test": "2013-12-01 00:00:00 -> 2014-02-28 00:00:00",
        },
        "models": {},
    }

    feature_names = None
    for name, cfg in models_spec.items():
        t0 = time.time()
        stages = build_common_stages(features_col="features", scale=cfg["scale"]) + [cfg["estimator"]]
        pipeline = Pipeline(stages=stages)
        fitted = pipeline.fit(train_df)
        elapsed = round(time.time() - t0, 1)

        out_path = models_root / name
        save_pipeline_clean(fitted, out_path)

        if feature_names is None:
            feature_names = extract_feature_names(fitted, train_df)

        reg_model = fitted.stages[-1]
        extra_meta = {}
        if name == "linear_regression":
            extra_meta["intercept"] = float(reg_model.intercept)
            extra_meta["coefficients"] = dict(zip(feature_names, [float(x) for x in reg_model.coefficients]))
        else:
            imps = [float(x) for x in reg_model.featureImportances]
            pairs = sorted(zip(feature_names, imps), key=lambda x: x[1], reverse=True)
            extra_meta["feature_importances"] = [{"feature": f, "importance": v} for f, v in pairs]

        training_info["models"][name] = {
            "path": str(out_path.relative_to(PROJECT_ROOT)),
            "train_duration_sec": elapsed,
            "params": cfg["params"],
            **extra_meta,
        }
        print(f"## [TRAIN v2] {name:18s} | duree={elapsed} s | sauvegarde={out_path}")

    train_df.unpersist()
    training_info["feature_names"] = feature_names
    training_info["total_train_duration_sec"] = round(time.time() - t_start, 1)

    spec_path = models_root / "mlflow_run_spec.json"
    spec_path.write_text(json.dumps(training_info, indent=2), encoding="utf-8")
    print(f"## Entrainement v2 termine en {training_info['total_train_duration_sec']} s | {spec_path}")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
