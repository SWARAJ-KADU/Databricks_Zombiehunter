-- Databricks SQL: supply catalog and schema as named parameters.
-- Execute statements individually if the editor requires it.
USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

-- No duplicate canonical identifiers (expected zero rows).
SELECT asset_id, count(*) AS n
FROM silver_asset_inventory GROUP BY asset_id HAVING count(*) > 1;

-- Asset classification and protection reason.
SELECT asset_id, asset_type, health_status, detection_reason
FROM asset_health_gold ORDER BY asset_type, asset_id;

-- Confirm all edge endpoints exist in the graph (expected zero rows).
SELECT source_node_id AS missing_id FROM silver_dependency_edges
LEFT ANTI JOIN silver_dependency_nodes ON source_node_id = node_id
UNION
SELECT target_node_id FROM silver_dependency_edges
LEFT ANTI JOIN silver_dependency_nodes ON target_node_id = node_id;

-- Review unpriced/ambiguous records instead of treating them as zero.
SELECT record_id, pricing_status FROM silver_billing_cost
WHERE pricing_status <> 'PRICE_AVAILABLE';

-- Chain summaries and member order (never sum summary amounts across joined members).
SELECT chain_id, chain_asset_count, chain_status, estimated_monthly_savings, cost_currency, savings_coverage
FROM dead_dependency_chains_gold;
SELECT chain_id, asset_id, dependency_depth, proposed_action_order
FROM dead_dependency_chain_members_gold ORDER BY chain_id, proposed_action_order;

-- Recommendations with conditional savings.
SELECT asset_id, zombie_category, recommended_action, recommendation_status,
       estimated_monthly_savings, cost_currency, cost_quality
FROM optimization_recommendations_gold ORDER BY estimated_monthly_savings DESC NULLS LAST;

-- Current owner decisions and notification status (does not require Gold refresh).
SELECT * FROM review_status_view ORDER BY asset_id;
-- Administrators only: duplicates must be zero; no fictional external delivery.
SELECT request_id, COUNT(*) AS n FROM review_requests GROUP BY request_id HAVING COUNT(*) > 1;
SELECT request_id FROM review_requests WHERE source_mode <> 'live' AND notification_status IN ('GATEWAY_ACCEPTED','SENDING','DELIVERY_UNCERTAIN');
-- Review and action audit. Restrict access to trusted administrators.
SELECT asset_id, decision, action_status, reviewed_evaluated_at, decision_at FROM review_requests;
SELECT asset_id, operation, status, recorded_at, detail FROM action_history ORDER BY recorded_at DESC;
