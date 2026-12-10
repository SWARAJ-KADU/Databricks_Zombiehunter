"""The bundle supplies configuration; no workspace-specific names live here."""
import re


# Accept simple Unity Catalog identifiers and reject malformed SQL identifiers.
def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', value):
        raise ValueError(f'Use a simple catalog/schema identifier, got {value!r}')
    return value


def get(source, key):
    if isinstance(source, dict):
        return source[key]
    return source.conf.get('zombiehunter.' + key)


def namespace(source):
    return '.'.join(identifier(get(source, key)) for key in ('catalog', 'schema'))


def table(source, name):
    return f'{namespace(source)}.{identifier(name)}'


# Defaults for deployment are defined only in databricks.yml.
POLICY_KEYS = (
    'job_inactivity_days', 'pipeline_inactivity_days', 'table_inactivity_days',
    'new_asset_grace_days', 'evidence_lag_hours', 'max_graph_nodes',
    'max_graph_edges', 'billing_window_days', 'billing_lag_days',
)


def config(source):
    settings = {key: int(get(source, key)) for key in POLICY_KEYS}
    for key, value in settings.items():
        if value < 0 or (value == 0 and key not in ('new_asset_grace_days', 'billing_lag_days')):
            raise ValueError(f'Invalid policy value: {key}={value}')
    settings['source_mode'] = get(source, 'source_mode')
    if settings['source_mode'] not in ('synthetic', 'live'):
        raise ValueError('source_mode must be synthetic or live')
    settings['internal_node_ids'] = [value.strip() for value in get(source, 'internal_node_ids').split(',') if value.strip()]
    return settings
