"""Анализ обучающих данных из файлов или PostgreSQL без меток тестовой выборки."""

import json
from pathlib import Path

import numpy as np
import pandas as pd

from src.data.preparation import COLUMNS, SIGNALS
from src.etl_pipeline import dataframe, read_observations
from src.utils.config import ROOT, connect


def build_eda(output_dir=None, source='files', prepared=None):
    import matplotlib.pyplot as plt
    import seaborn as sns

    output_dir = Path(output_dir) if output_dir else ROOT / 'docs/eda'
    output_dir.mkdir(parents=True, exist_ok=True)
    if source == 'files':
        from src.data.local_preparation import prepare_local

        prepared = prepared if prepared is not None else prepare_local()
        etl_report = prepared['report']
        dataset, run_id = etl_report['dataset'], etl_report['run_id']
        raw = prepared['raw'].loc[prepared['raw'].source_split == 'train'].copy()
        cleaned = prepared['cleaned'].loc[prepared['cleaned'].source_split == 'train'].copy()
        feature_rows = prepared['features'].loc[prepared['features'].source_split == 'train']
        features = feature_rows.groupby(['ml_split','target','is_eval_point']).size().reset_index(name='rows')
        layer_counts = pd.DataFrame([
            {'layer':name,'rows':len(prepared[name])}
            for name in ['raw','cleaned','enriched','features']
        ])
    elif source == 'postgres':
        return _build_postgres_eda(output_dir)
    else:
        raise ValueError('source must be files or postgres')
    return _describe(raw,cleaned,features,etl_report,dataset,run_id,layer_counts,output_dir,source)


def _build_postgres_eda(output_dir):
    with connect() as conn:
        run = conn.execute('SELECT run_id,dataset,report FROM meta.latest_completed_run').fetchone()
        if not run:
            raise RuntimeError('Run the ETL first')
        run_id, dataset, etl_report = run
        raw = read_observations(conn, run_id, dataset, 'train')
        cleaned = dataframe(conn, '''SELECT * FROM cleaned.observations
            WHERE run_id=%s AND source_split='train' ORDER BY engine_id,cycle''', (run_id,))
        features = dataframe(conn, '''SELECT ml_split, target, is_eval_point, count(*) AS rows
            FROM features.observations WHERE run_id=%s AND source_split='train'
            GROUP BY ml_split,target,is_eval_point ORDER BY ml_split,target,is_eval_point''', (run_id,))
        layer_counts = dataframe(conn, '''
            SELECT 'raw_observations' AS layer,count(*) AS rows FROM raw.observations r
                JOIN meta.run_sources s USING(file_id) WHERE s.run_id=%s
            UNION ALL SELECT 'raw_rul',count(*) FROM raw.rul_final r
                JOIN meta.run_sources s USING(file_id) WHERE s.run_id=%s
            UNION ALL SELECT 'cleaned',count(*) FROM cleaned.observations WHERE run_id=%s
            UNION ALL SELECT 'enriched',count(*) FROM enriched.observations WHERE run_id=%s
            UNION ALL SELECT 'features',count(*) FROM features.observations WHERE run_id=%s
            ''', (run_id,) * 5)
    return _describe(raw,cleaned,features,etl_report,dataset,run_id,layer_counts,output_dir,'postgres')


def _describe(raw,cleaned,features,etl_report,dataset,run_id,layer_counts,output_dir,source):
    import matplotlib.pyplot as plt
    import seaborn as sns

    raw['rul'] = raw.groupby('engine_id').cycle.transform('max') - raw.cycle
    raw['target'] = (raw.rul <= 30).astype(int)
    numeric = raw[[*COLUMNS, 'rul', 'target']].replace([np.inf,-np.inf],np.nan)
    describe = numeric.describe(percentiles=[.01,.25,.5,.75,.99]).T
    describe['missing'] = numeric.isna().sum()
    describe['nunique'] = numeric.nunique()
    describe.to_csv(output_dir / 'numeric_statistics.csv')
    correlation = numeric[[*SIGNALS,'rul','target']].corr(method='pearson')
    correlation.to_csv(output_dir / 'correlations.csv')
    q1, q3 = numeric[SIGNALS].quantile(.25), numeric[SIGNALS].quantile(.75)
    iqr = q3-q1
    outliers = (numeric[SIGNALS].lt(q1-1.5*iqr) | numeric[SIGNALS].gt(q3+1.5*iqr)).sum()
    outlier_stats = pd.DataFrame({'iqr':iqr,'outside_1_5iqr':outliers,
                                 'cleaning_clipped_train_source':pd.Series(etl_report.get(
                                     'outliers_by_signal_train_source', {}))}).reindex(SIGNALS)
    outlier_stats.to_csv(output_dir / 'outliers.csv')
    features.to_csv(output_dir / 'label_balance_windows.csv', index=False)
    layer_counts.to_csv(output_dir / 'layer_counts.csv',index=False)
    constants = numeric[SIGNALS].nunique()
    constants = constants[constants <= 1].index.tolist()
    lifetimes = raw.groupby('engine_id').cycle.max()
    balance = raw.target.value_counts().sort_index()
    category_stats = {
        'dataset': {dataset: len(raw)},
        'source_split': {'train': len(raw)},
        'ml_split': cleaned.ml_split.value_counts().astype(int).to_dict(),
        'engine_id': 'Identifier; not a model feature or a category to encode',
        'operating_regime': 'FD001: one regime; setting values are numeric, no one-hot encoding',
    }
    (output_dir / 'categorical_statistics.json').write_text(json.dumps(category_stats,ensure_ascii=False,indent=2)+'\n')
    high_pairs = []
    corr_signals = correlation.loc[SIGNALS,SIGNALS]
    for i, a in enumerate(SIGNALS):
        for b in SIGNALS[i+1:]:
            value = corr_signals.loc[a,b]
            if pd.notna(value) and abs(value) >= .9:
                high_pairs.append({'first':a,'second':b,'pearson':float(value)})
    summary = {
        'dataset':dataset,'run_id':str(run_id),'source':source,
        'eda_scope':'official train only; test not inspected for EDA',
        'rows':len(raw),'original_columns':len(COLUMNS),'engines':int(raw.engine_id.nunique()),
        'missing_values':int(numeric[COLUMNS].isna().to_numpy().sum()),
        'duplicate_observations':int(raw.duplicated(COLUMNS).sum()),
        'constant_signals':constants,
        'target_counts':{str(k):int(v) for k,v in balance.items()},
        'positive_fraction':float(raw.target.mean()),
        'lifetime_cycles':{'min':int(lifetimes.min()),'median':float(lifetimes.median()),'max':int(lifetimes.max())},
        'strong_correlations':high_pairs,
        'target_correlations':{k:float(v) for k,v in correlation['target'].drop(['rul','target']).dropna().items()},
        'raw_iqr_flags':int(outliers.sum()),
        'etl_run_id':str(run_id),
    }
    (output_dir / 'summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    sns.set_theme(style='whitegrid')
    fig,axes = plt.subplots(2,4,figsize=(15,7))
    for ax,signal in zip(axes.flat,['sensor_02','sensor_03','sensor_04','sensor_07','sensor_11','sensor_12','sensor_15','sensor_20']):
        ax.hist(raw[signal],bins=35,color='#377eb8',alpha=.85)
        ax.set_title(signal)
        ax.set_ylabel('Count')
    fig.suptitle(f'{dataset}: sensor distributions (official train)')
    fig.tight_layout()
    fig.savefig(output_dir/'sensor_distributions.png',dpi=150)
    plt.close(fig)
    variable = [c for c in SIGNALS if c not in constants]
    fig,ax = plt.subplots(figsize=(13,11))
    sns.heatmap(correlation.loc[variable,variable],vmin=-1,vmax=1,cmap='coolwarm',ax=ax,square=True)
    ax.set_title(f'{dataset}: Pearson correlations, variable signals (train)')
    fig.tight_layout()
    fig.savefig(output_dir/'correlations.png',dpi=150)
    plt.close(fig)
    fig,axes = plt.subplots(1,2,figsize=(11,4))
    axes[0].bar(['RUL > 30','RUL <= 30'],balance.reindex([0,1],fill_value=0),color=['#377eb8','#e67e22'])
    axes[0].set_title('Target balance (all official train cycles)')
    axes[0].set_ylabel('Cycles')
    axes[1].hist(lifetimes,bins=20,color='#377eb8')
    axes[1].set_title('Engine lifetime distribution (train)')
    axes[1].set_xlabel('Cycles until failure')
    fig.tight_layout()
    fig.savefig(output_dir/'target_and_lifetimes.png',dpi=150)
    plt.close(fig)
    box_signals = ['sensor_02','sensor_03','sensor_04','sensor_07','sensor_11','sensor_12','sensor_15','sensor_20']
    zvalues=(raw[box_signals]-raw[box_signals].mean())/raw[box_signals].std(ddof=0)
    fig,ax=plt.subplots(figsize=(12,5))
    sns.boxplot(data=zvalues,ax=ax,color='#78a9cf')
    ax.set_title('Sensor outliers: standardized for display only (train)')
    ax.set_ylabel('Standard deviations from mean')
    fig.tight_layout()
    fig.savefig(output_dir/'outliers.png',dpi=150)
    plt.close(fig)
    return {'summary':summary,'structure':raw[COLUMNS].dtypes.astype(str).to_frame('dtype'),
            'statistics':describe,'categories':category_stats,'correlations':correlation,
            'outliers':outlier_stats,'window_balance':features,'layer_counts':layer_counts}


if __name__ == '__main__':
    result = build_eda()
    print(json.dumps(result['summary'],ensure_ascii=False,indent=2))
