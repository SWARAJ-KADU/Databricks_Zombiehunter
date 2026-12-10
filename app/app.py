"""Owner inbox and evidence explorer. App identity writes; OBO identity is verified by SQL."""
import os
import re
from urllib.parse import urlsplit
import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config, oauth_service_principal

st.set_page_config(page_title='ZombieHunter', layout='wide')
st.title('ZombieHunter')


def identifier(value):
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', value):
        raise ValueError('Invalid configured catalog or schema')
    return value


namespace = '.'.join(identifier(os.environ[k]) for k in ('CATALOG','SCHEMA'))
warehouse = os.environ['DATABRICKS_WAREHOUSE_ID']
lag = int(os.environ['EVIDENCE_LAG_HOURS'])
if lag <= 0: raise ValueError('Invalid evidence age')
config = Config()
host = urlsplit(config.host).hostname
http_path = f'/sql/1.0/warehouses/{warehouse}'


def connection(user_token=None):
    args = dict(server_hostname=host, http_path=http_path)
    if user_token:
        return sql.connect(**args, access_token=user_token)
    return sql.connect(**args, credentials_provider=lambda: oauth_service_principal(config))


def query(statement, params=None, token=None):
    with connection(token) as conn, conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
        cur.execute(statement, params or {})
        if cur.description:
            return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


# No fallback to app identity for authorization. Identity is verified with the user's token.
token = st.context.headers.get('x-forwarded-access-token')
if not token:
    st.error('User authorization is required. Enable the sql scope and grant warehouse CAN USE.')
    st.stop()
try:
    user = str(query('SELECT current_user() AS identity', token=token).iloc[0]['identity'])
except Exception:
    st.error('Unable to verify your Databricks identity. Check user authorization and warehouse access.')
    st.stop()
st.caption(f'Signed in as {user}')
requests = f'{namespace}.review_requests'
page = st.sidebar.radio('Page', ['My inbox','Dependency explorer','My action history'])
try:
    if page == 'My inbox':
        rows = query(f'''SELECT request_id, asset_id, asset_name, recommended_action, detection_reason,
            source_mode, estimated_monthly_savings, cost_currency, evaluated_at, decision,
            notification_status, action_status FROM {requests}
            WHERE lower(owner)=lower(:owner) AND is_current ORDER BY asset_name''', {'owner':user})
        if rows.empty:
            st.info('No current requests assigned to your identity.')
        else:
            st.dataframe(rows.drop(columns=['request_id']), hide_index=True, use_container_width=True)
            pending = rows[rows.decision == 'PENDING']
            if not pending.empty:
                choices = dict(zip(pending.request_id, pending.asset_id))
                selected = st.selectbox('Review request', list(choices), format_func=choices.get)
                row = pending[pending.request_id==selected].iloc[0]
                st.write(row.detection_reason)
                st.warning('Approval records your decision. Only a separate guarded demo operation can change a real job.')
                with st.form('review'):
                    decision = st.radio('Decision', ['APPROVED','REJECTED','NEEDS_MORE_EVIDENCE'])
                    notes = st.text_area('Notes', max_chars=2000)
                    if st.form_submit_button('Save decision'):
                        # Snapshot compare-and-set; concurrent refresh/approval cannot silently overwrite.
                        query(f'''UPDATE {requests} SET decision=:decision, reviewer=:owner,
                            decision_at=current_timestamp(), reviewed_evaluated_at=evaluated_at, notes=:notes
                            WHERE request_id=:id AND lower(owner)=lower(:owner) AND is_current
                            AND decision='PENDING' AND evaluated_at >= current_timestamp() - INTERVAL {lag} HOURS
                            AND evaluated_at=CAST(:snapshot AS TIMESTAMP)''',
                            {'decision':decision,'owner':user,'notes':notes,'id':selected,'snapshot':row.evaluated_at.to_pydatetime() if hasattr(row.evaluated_at, 'to_pydatetime') else row.evaluated_at})
                        check=query(f'SELECT decision, reviewer FROM {requests} WHERE request_id=:id AND lower(owner)=lower(:owner)',{'id':selected,'owner':user})
                        if not check.empty and check.iloc[0].decision==decision and check.iloc[0].reviewer==user:
                            st.success('Decision recorded. Refresh to see the latest state.')
                        else: st.warning('Request changed during review; reload before trying again.')
    elif page == 'Dependency explorer':
        # User's own UC grants apply to these evidence queries.
        data=query(f'SELECT asset_id, health_status, detection_reason, protection_seed_id, chain_id FROM {namespace}.asset_health_gold LIMIT 1000', token=token)
        if not data.empty:
            asset=st.selectbox('Asset',data.asset_id.tolist())
            st.dataframe(data[data.asset_id==asset],hide_index=True)
            edges=query(f'''SELECT source_node_id,target_node_id,relationship_type FROM {namespace}.silver_dependency_edges
                         WHERE source_node_id=:asset OR target_node_id=:asset LIMIT 100''',{'asset':asset},token)
            st.dataframe(edges,hide_index=True)
            def quote(s):
                return '"'+str(s).replace('\\','\\\\').replace('"','\\"').replace('\n',' ')+'"'
            dot='digraph dependencies { rankdir=LR; '+ '; '.join(f'{quote(r.source_node_id)} -> {quote(r.target_node_id)}' for r in edges.itertuples())+'; }'
            if not edges.empty: st.graphviz_chart(dot)
        else: st.info('No asset evidence available yet.')
    else:
        st.dataframe(query(f'''SELECT asset_id, decision, reviewer, decision_at, notes, action_status
            FROM {requests} WHERE lower(owner)=lower(:owner) ORDER BY decision_at DESC''',{'owner':user}),hide_index=True)
        st.dataframe(query(f'''SELECT a.asset_id,a.operation,a.status,a.recorded_at,a.detail
            FROM {namespace}.action_history a JOIN {requests} r ON a.request_id=r.request_id
            WHERE lower(r.owner)=lower(:owner) ORDER BY a.recorded_at DESC''',{'owner':user}),hide_index=True)
except Exception:
    st.error('Unable to access the requested data. Check the app service principal grants, your UC grants, and whether refresh has completed.')
