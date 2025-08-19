import os
import pandas as pd

def read_csv(path: str) -> pd.DataFrame:
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing file: {path}")
    return pd.read_csv(path)

def resolve(path_or_dir: str, *parts) -> str:
    return os.path.join(path_or_dir, *parts)
