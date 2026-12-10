"""Small pure helpers, shared by the notification and demo action notebooks."""
import hashlib
import json


def owner_from_acl(acl):
    owners = set()
    for entry in acl or []:
        if any(p.get('permission_level') == 'IS_OWNER' and not p.get('inherited', False)
               for p in entry.get('all_permissions', [])):
            for key in ('user_name', 'service_principal_name', 'group_name'):
                if entry.get(key):
                    owners.add(entry[key])
    return next(iter(owners)) if len(owners) == 1 else None


def request_id(recommendation, owner):
    # Stable across refreshes, but material changes in owner/action/evidence reopen review.
    fields = ['recommendation_id', 'asset_id', 'recommended_action', 'zombie_category',
              'chain_id', 'detection_reason', 'source_mode']
    payload = [recommendation.get(key) for key in fields] + [owner]
    return hashlib.sha256(json.dumps(payload, separators=(',', ':'), default=str).encode()).hexdigest()


def is_demo_job(settings, expected_marker):
    return (bool(expected_marker) and settings.get('tags', {}).get('zombiehunter.demo') == expected_marker
            and settings.get('schedule') is not None and not settings.get('continuous')
            and not settings.get('trigger') and not settings.get('triggers'))
