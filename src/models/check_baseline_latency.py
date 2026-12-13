"""Проверка времени отклика базовой модели на обучающих данных FD001 без обращения к тестовой выборке."""

import argparse
import hashlib
import io
import json
import platform
from pathlib import Path
import time
import zipfile

import numpy as np
import scipy
import sklearn
import threadpoolctl
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from threadpoolctl import threadpool_limits


SOURCE_URL = (
    "https://phm-datasets.s3.amazonaws.com/NASA/"
    "6.+Turbofan+Engine+Degradation+Simulation+Data+Set.zip"
)
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_train(data_dir, archive):
    if archive:
        content = Path(archive).read_bytes()
        with zipfile.ZipFile(io.BytesIO(content)) as outer:
            nested = next(n for n in outer.namelist() if n.endswith('/CMAPSSData.zip'))
            with zipfile.ZipFile(io.BytesIO(outer.read(nested))) as inner:
                name = next(n for n in inner.namelist() if n.endswith('train_FD001.txt'))
                raw = inner.read(name)
        input_source = str(Path(archive))
    else:
        train_path = data_dir / 'train_FD001.txt'
        raw = train_path.read_bytes()
        input_source = str(train_path)
    return np.loadtxt(io.BytesIO(raw)), hashlib.sha256(raw).hexdigest(), input_source


def run(data_dir, archive, output):
    data, checksum, input_source = load_train(data_dir, archive)
    assert data.shape[1] == 26 and np.isfinite(data).all()
    train_ids, validation_ids = train_test_split(
        np.unique(data[:, 0]).astype(int), test_size=0.2, random_state=42
    )
    assert not set(train_ids) & set(validation_ids)
    x_train, y_train, windows = [], [], []
    cutoffs = {}
    rng = np.random.RandomState(42)
    for engine_id in sorted(np.unique(data[:, 0]).astype(int)):
        rows = data[data[:, 0] == engine_id]
        assert np.array_equal(rows[:, 1], np.arange(1, len(rows) + 1))
        if engine_id in train_ids:
            x_train.extend(rows[29:, 2:])
            y_train.extend((len(rows) - rows[29:, 1] <= 30).astype(int))
        else:
            cutoff = int(rng.randint(30, len(rows)))
            cutoffs[str(engine_id)] = cutoff
            windows.append(rows[cutoff - 30:cutoff, 2:].copy())
    model = make_pipeline(
        StandardScaler(),
        LogisticRegression(C=1.0, class_weight='balanced', max_iter=2000, random_state=42),
    )
    with threadpool_limits(limits=1):
        model.fit(np.asarray(x_train), np.asarray(y_train))
        assert model[-1].n_iter_.max() < model[-1].max_iter

        def predict(window):
            return float(model.predict_proba(window[-1:].copy())[0, 1])

        for i in range(100):
            predict(windows[i % len(windows)])
        durations = []
        for i in range(1000):
            window = windows[i % len(windows)]
            start = time.perf_counter_ns()
            risk = predict(window)
            durations.append((time.perf_counter_ns() - start) / 1_000_000)
            assert 0 <= risk <= 1

    cpu = platform.processor()
    cpuinfo = Path('/proc/cpuinfo')
    if cpuinfo.exists():
        cpu = next((line.split(':', 1)[1].strip() for line in cpuinfo.read_text().splitlines()
                    if line.startswith('model name')), cpu)
    report = {
        'hypothesis': 'H3: baseline preprocessing and inference take less than 50 ms',
        'scope': 'Warmed CPU, batch_size=1, one native thread; no API, disk or network',
        'source_url': SOURCE_URL,
        'input_source': input_source,
        'train_fd001_sha256': checksum,
        'official_test_accessed': False,
        'train_rows': int(len(x_train)),
        'train_engine_ids': sorted(train_ids.tolist()),
        'validation_cutoffs': cutoffs,
        'baseline': 'StandardScaler + LogisticRegression on 24 current-cycle features',
        'model_parameters': model[-1].get_params(),
        'versions': {
            'python': platform.python_version(), 'numpy': np.__version__,
            'scipy': scipy.__version__, 'scikit-learn': sklearn.__version__,
            'threadpoolctl': threadpoolctl.__version__,
        },
        'hardware': {'cpu': cpu, 'platform': platform.platform(), 'native_threads': 1},
        'clock': time.get_clock_info('perf_counter').implementation,
        'warmup_calls': 100,
        'measured_calls': len(durations),
        'unique_windows': len(windows),
        'latency_ms': {
            'median': float(np.median(durations)),
            'p95': float(np.percentile(durations, 95)),
            'p99': float(np.percentile(durations, 99)),
            'max': float(np.max(durations)),
        },
        'limit_ms': 50,
        'violations': sum(t >= 50 for t in durations),
        'confirmed_in_this_run': bool(max(durations) < 50),
        'durations_ms': durations,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({key: report[key] for key in (
        'train_rows', 'versions', 'hardware', 'unique_windows',
        'latency_ms', 'violations', 'confirmed_in_this_run',
    )}, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    sources = parser.add_mutually_exclusive_group()
    sources.add_argument(
        '--data-dir', type=Path, default=PROJECT_ROOT / 'data' / 'raw',
        help='Directory containing train_FD001.txt; default: project data/raw directory',
    )
    sources.add_argument('--archive', help='Use a local original NASA ZIP instead of data/raw')
    parser.add_argument(
        '--output', type=Path,
        default=PROJECT_ROOT / 'docs' / 'experiments' / 'baseline_latency.json',
    )
    args = parser.parse_args()
    run(args.data_dir, args.archive, args.output)
