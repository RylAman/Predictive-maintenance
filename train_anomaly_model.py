# train_anomaly_model.py
import pandas as pd
import joblib
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import MinMaxScaler
import numpy as np

# --- CONFIG ---
CSV_PATH = "ai4i_sample_dataset.csv"
ARTIFACT_PATH = "anomaly_artifacts.pkl"
FEATURES = [
    "air_temperature",
    "process_temperature",
    "rotational_speed",
    "torque",
    "tool_wear",
]
RANDOM_STATE = 42
CONTAMINATION = 0.02  # tune if needed
# ----------------

print("Loading dataset:", CSV_PATH)
df = pd.read_csv(CSV_PATH)

# Ensure required columns exist
missing = [c for c in FEATURES if c not in df.columns]
if missing:
    raise SystemExit(f"Missing required columns in CSV: {missing}")

# Extract training matrix
X = df[FEATURES].astype(float).values

# Scale features
scaler = MinMaxScaler()
X_scaled = scaler.fit_transform(X)
print("Fitted MinMaxScaler. Feature mins:", scaler.data_min_, "maxs:", scaler.data_max_)

# Train IsolationForest
model = IsolationForest(
    n_estimators=200,
    contamination=CONTAMINATION,
    random_state=RANDOM_STATE
)
model.fit(X_scaled)
print("IsolationForest trained.")

# Compute decision_function range
df_scores = model.decision_function(X_scaled)
df_min = float(np.min(df_scores))
df_max = float(np.max(df_scores))
print(f"Decision function range on training set: min={df_min:.6f}, max={df_max:.6f}")

# Compute useful process_temperature percentiles (direct from dataframe)
p50 = float(np.percentile(df["process_temperature"], 50))
p75 = float(np.percentile(df["process_temperature"], 75))
p90 = float(np.percentile(df["process_temperature"], 90))
print(f"process_temperature percentiles: p50={p50:.2f}, p75={p75:.2f}, p90={p90:.2f}")

# Save everything
artifacts = {
    "model": model,
    "scaler": scaler,
    "df_min": df_min,
    "df_max": df_max,
    "features": FEATURES,
    "process_temp_p50": p50,
    "process_temp_p75": p75,
    "process_temp_p90": p90,
}

joblib.dump(artifacts, ARTIFACT_PATH)
print("Saved artifacts to", ARTIFACT_PATH)
print("✅ Training complete.")
