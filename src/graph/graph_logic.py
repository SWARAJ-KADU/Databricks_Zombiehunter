"""Pure Python graph engine. No Spark actions or Databricks dependencies."""
from collections import defaultdict, deque
from datetime import timedelta
from hashlib import sha256
import json
import heapq


def reverse_bfs(edges, seeds):
    reverse = defaultdict(set)
    for a,b in edges:
        reverse[b].add(a)
    result = {s:(0,s) for s in sorted(set(seeds))}
    queue=deque(result)
    while queue:
        v=queue.popleft()
        for u in sorted(reverse[v]):
            if u not in result:
                result[u]=(result[v][0]+1,result[v][1]); queue.append(u)
    return result


def components(edges, eligible):
    """Weak components; Kahn cycle detection and downstream-first order for DAGs."""
    eligible=set(eligible); outgoing=defaultdict(set); incoming=defaultdict(set)
    for a,b in edges:
        if a in eligible and b in eligible:
            outgoing[a].add(b); incoming[b].add(a)
    visited=set(); result={}
    for start in sorted(eligible):
        if start in visited: continue
        members={start}; visited.add(start); q=deque([start])
        while q:
            u=q.popleft()
            for v in outgoing[u]|incoming[u]:
                if v not in visited: visited.add(v); members.add(v); q.append(v)
        roots=sorted(v for v in members if not incoming[v]); degrees={v:len(incoming[v]) for v in members}
        heap=list(roots); heapq.heapify(heap); order=[]
        while heap:
            v=heapq.heappop(heap); order.append(v)
            for u in outgoing[v]:
                degrees[u]-=1
                if degrees[u]==0: heapq.heappush(heap,u)
        cycle=len(order)!=len(members)
        depth={r:0 for r in roots}; q=deque(roots)
        while q:
            u=q.popleft()
            for v in sorted(outgoing[u]):
                if v not in depth: depth[v]=depth[u]+1; q.append(v)
        chain_id=sha256(json.dumps(sorted(members),separators=(',',':')).encode()).hexdigest()
        removal={v:n+1 for n,v in enumerate(reversed(order))} if not cycle else {}
        for v in members:
            result[v]=dict(chain_id=chain_id,root_asset_ids=roots,dependency_depth=depth.get(v),chain_asset_count=len(members),has_cycle=cycle,proposed_action_order=removal.get(v))
    return result


def coverage_ok(rows, required, now, days, lag_hours):
    """Require fresh explicitly certified coverage across the entire monitored scope."""
    for source in required:
        matches=[r for r in rows if r['source_name']==source]
        if len(matches)!=1: return False
        r=matches[0]; start=r.get('coverage_start'); end=r.get('coverage_end'); checked=r.get('verified_at')
        if not (r.get('is_complete') is True and start and end and checked and
                start<=now-timedelta(days=days) and now-timedelta(hours=lag_hours)<=end<=now and
                now-timedelta(hours=lag_hours)<=checked<=now and start<=end<=checked): return False
    return True


def analyze(inventory, nodes, edges, business_seeds, uncertain_seeds, coverage, now, cfg):
    """Classify current assets and group candidates; never authorize destructive actions."""
    edges=set(edges); inventory={r['asset_id']:r for r in inventory}; nodes=set(nodes)|set(inventory)
    outgoing=defaultdict(set); incoming=defaultdict(set)
    for a,b in edges: outgoing[a].add(b); incoming[b].add(a); nodes.update((a,b))
    protected_tags={a for a,r in inventory.items() if r.get('is_protected') is True}
    protection=reverse_bfs(edges,set(business_seeds)|protected_tags)
    review_seeds=set(uncertain_seeds)
    preliminary={}
    base_sources={'lineage','query_history','inventory','consumer_visibility'}
    def recent(value,days): return value is not None and value>=now-timedelta(days=days)
    for a,r in inventory.items():
        kind=r['asset_type']; group=r['asset_group']; workload=group=='WORKLOAD'
        days=cfg['job_inactivity_days'] if kind=='JOB' else cfg['pipeline_inactivity_days'] if kind=='PIPELINE' else cfg['table_inactivity_days']
        required=base_sources|({'job_runs'} if kind=='JOB' else {'pipeline_updates'} if kind=='PIPELINE' else set())
        complete=coverage_ok(coverage,required,now,days,cfg['evidence_lag_hours'])
        created=r.get('created_at'); altered=r.get('last_altered_at'); grace=recent(created,cfg['new_asset_grace_days']) or recent(altered,cfg['new_asset_grace_days'])
        business=r.get('last_business_consumption_at'); run=r.get('last_run_at')
        activity=run if workload else business
        category=None
        if a in protected_tags: status,reason='PROTECTED','Explicit governance tag'
        elif a in business_seeds or recent(business,days): status,reason='ACTIVE','Recent observed business consumption'
        elif a in protection: status,reason='PROTECTED','Upstream of active or explicitly protected asset'
        elif group=='CONSUMER': status,reason='REVIEW_REQUIRED','Observed consumer; current lifecycle and ownership not verified'
        elif not complete: status,reason='UNKNOWN','Monitoring scope or evidence coverage is not certified'
        elif created is None or grace: status,reason='REVIEW_REQUIRED','Unknown age or new/recently changed asset'
        elif kind in {'FOREIGN','MANAGED_SHALLOW_CLONE','EXTERNAL_SHALLOW_CLONE'} or a.startswith('UNKNOWN_RELATION:'):
            status,reason='REVIEW_REQUIRED','Unsupported or shared-storage relation'
        elif workload and r.get('has_unfinished_run'): status,reason='REVIEW_REQUIRED','Run may still be active; validate state'
        elif workload and not any(x in inventory and inventory[x]['asset_group']=='UC_RELATION' for x in outgoing[a]):
            # Dormant jobs with no output can still be important side-effect workloads.
            status,reason='REVIEW_REQUIRED','No verified data output; side effects or schedule may be important'
        elif workload:
            # A dormant scheduled workload may be seasonal; human review is always required.
            status='ZOMBIE_CANDIDATE'; category=('RUNNING_UNUSED_JOB' if recent(run,days) else 'DORMANT_JOB') if kind=='JOB' else ('UNUSED_PIPELINE' if recent(run,days) else 'DORMANT_PIPELINE'); reason='Observed outputs have no known active consumer; verify schedule and non-data side effects'
        else:
            status='ZOMBIE_CANDIDATE'; category={'VIEW':'UNUSED_VIEW','MATERIALIZED_VIEW':'UNUSED_MATERIALIZED_VIEW','STREAMING_TABLE':'UNUSED_STREAMING_TABLE','METRIC_VIEW':'UNUSED_METRIC_VIEW'}.get(kind,'INACTIVE_TABLE'); reason='No recent verified business consumption or active downstream dependency'
        if status in ('UNKNOWN','REVIEW_REQUIRED'): review_seeds.add(a)
        preliminary[a]=dict(asset_id=a,health_status=status,detection_reason=reason,zombie_category=category,inactivity_threshold_days=days,evidence_status='AVAILABLE' if complete else 'INSUFFICIENT',is_within_grace_period=grace,last_activity_at=activity,days_since_activity=(now-activity).days if activity else None,upstream_count=len(incoming[a]),downstream_count=len(outgoing[a]),is_upstream_of_active_consumer=a in protection,protection_seed_id=protection.get(a,(None,None))[1],minimum_protection_depth=protection.get(a,(None,None))[0])
    # All unresolved downstream nodes and non-candidate boundaries block upstream candidates.
    # Storage paths are also blockers if downstream; as upstream inputs they do not block a chain.
    review_seeds.update(nodes-set(inventory)-set(protection))
    blockers=reverse_bfs(edges,review_seeds)
    for a,r in preliminary.items():
        if r['health_status']=='ZOMBIE_CANDIDATE' and a in blockers:
            r.update(health_status='REVIEW_REQUIRED',zombie_category=None,detection_reason='Unverified downstream dependency or ambiguous read: '+blockers[a][1])
    eligible={a for a,r in preliminary.items() if r['health_status']=='ZOMBIE_CANDIDATE'}
    chains=components(edges,eligible)
    for a,r in preliminary.items():
        r.update(chains.get(a,{})); r['confidence_level']='MEDIUM' if a in eligible else None
    # Keep non-inventory protected nodes for graph explanation.
    for a,(depth,seed) in protection.items():
        if a not in preliminary: preliminary[a]=dict(asset_id=a,health_status='PROTECTED',detection_reason='Observed graph dependency',is_upstream_of_active_consumer=True,protection_seed_id=seed,minimum_protection_depth=depth)
    return list(preliminary.values())
