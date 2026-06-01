from __future__ import annotations

import json
import sqlite3
import shutil
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from .lifecycle import local_now, parse_age_spec, parse_timestamp
from .model import (
    CaptureBatchMeta,
    CaptureMeta,
    DiffResult,
    Health,
    HealthStatus,
    NormalizedObject,
    ObjectRef,
    ReportingRole,
    summarize_diff,
)


SCHEMA = """
CREATE TABLE IF NOT EXISTS capture_batches (
  capture_batch_id INTEGER PRIMARY KEY AUTOINCREMENT,
  batch_uid TEXT UNIQUE,
  created_at TEXT,
  environment TEXT NOT NULL,
  foundation TEXT NOT NULL,
  provider TEXT NOT NULL,
  domain TEXT,
  label TEXT,
  run_type TEXT,
  retention_class TEXT,
  expires_at TEXT,
  is_pinned INTEGER DEFAULT 0,
  notes TEXT,
  capture_count INTEGER DEFAULT 0,
  failed_count INTEGER DEFAULT 0,
  status TEXT,
  previous_comparable_batch_id INTEGER,
  comparison_scope TEXT,
  comparison_eligible INTEGER DEFAULT 1,
  auto_diff_status TEXT,
  auto_diff_batch_id INTEGER,
  auto_diff_reason TEXT
);

CREATE TABLE IF NOT EXISTS capture_batch_members (
  capture_batch_id INTEGER NOT NULL,
  capture_id TEXT,
  cluster TEXT NOT NULL,
  status TEXT NOT NULL,
  error TEXT
);

CREATE TABLE IF NOT EXISTS captures (
  capture_id TEXT PRIMARY KEY,
  timestamp TEXT NOT NULL,
  environment TEXT NOT NULL,
  foundation TEXT,
  provider TEXT NOT NULL,
  domain TEXT,
  cluster TEXT NOT NULL,
  label TEXT,
  effective_kube_context TEXT,
  remote_host TEXT,
  run_type TEXT,
  retention_class TEXT,
  expires_at TEXT,
  is_pinned INTEGER DEFAULT 0,
  notes TEXT,
  warnings_json TEXT,
  skipped_optional_resources_json TEXT
);

CREATE TABLE IF NOT EXISTS capture_objects (
  capture_id TEXT NOT NULL,
  object_key TEXT NOT NULL,
  provider TEXT NOT NULL,
  cluster TEXT NOT NULL,
  namespace TEXT,
  kind TEXT NOT NULL,
  name TEXT NOT NULL,
  family TEXT NOT NULL,
  plugin TEXT NOT NULL,
  role TEXT NOT NULL,
  root_key TEXT,
  health_status TEXT,
  health_reason TEXT,
  config_json TEXT NOT NULL,
  evidence_json TEXT NOT NULL,
  PRIMARY KEY (capture_id, object_key)
);

CREATE TABLE IF NOT EXISTS diffs (
  diff_id INTEGER PRIMARY KEY AUTOINCREMENT,
  from_capture_id TEXT NOT NULL,
  to_capture_id TEXT NOT NULL,
  created_at TEXT DEFAULT CURRENT_TIMESTAMP,
  summary_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS diff_batches (
  batch_diff_id INTEGER PRIMARY KEY AUTOINCREMENT,
  created_at TEXT DEFAULT CURRENT_TIMESTAMP,
  foundation TEXT NOT NULL,
  provider TEXT NOT NULL,
  domain TEXT,
  from_capture_batch_id INTEGER,
  to_capture_batch_id INTEGER,
  from_batch_created_at TEXT,
  to_batch_created_at TEXT,
  from_label TEXT NOT NULL,
  to_label TEXT NOT NULL,
  matched_count INTEGER NOT NULL,
  unmatched_from_count INTEGER NOT NULL,
  unmatched_to_count INTEGER NOT NULL,
  summary_json TEXT NOT NULL,
  selection_source TEXT,
  selection_reason TEXT,
  trigger_mode TEXT,
  comparison_scope TEXT
);

CREATE TABLE IF NOT EXISTS diff_batch_members (
  batch_diff_id INTEGER NOT NULL,
  diff_id INTEGER NOT NULL,
  cluster TEXT NOT NULL,
  from_capture_id TEXT NOT NULL,
  to_capture_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS diff_batch_unmatched (
  batch_diff_id INTEGER NOT NULL,
  side TEXT NOT NULL,
  capture_id TEXT NOT NULL,
  cluster TEXT NOT NULL,
  label TEXT,
  reason TEXT
);

CREATE TABLE IF NOT EXISTS diff_details (
  diff_id INTEGER NOT NULL,
  object_key TEXT NOT NULL,
  provider TEXT NOT NULL,
  cluster TEXT NOT NULL,
  namespace TEXT,
  kind TEXT NOT NULL,
  name TEXT NOT NULL,
  family TEXT NOT NULL,
  change_type TEXT NOT NULL,
  severity TEXT NOT NULL,
  health_transition TEXT NOT NULL,
  summary TEXT NOT NULL,
  config_changes_json TEXT NOT NULL,
  supporting_evidence_json TEXT NOT NULL,
  suppressed INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS health_transitions (
  diff_id INTEGER NOT NULL,
  object_key TEXT NOT NULL,
  before_status TEXT,
  after_status TEXT,
  transition TEXT NOT NULL,
  severity TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS diff_items (
  diff_item_id INTEGER PRIMARY KEY AUTOINCREMENT,
  diff_id INTEGER NOT NULL,
  batch_diff_id INTEGER,
  created_at TEXT,
  foundation TEXT,
  provider TEXT,
  domain TEXT,
  cluster TEXT,
  from_label TEXT,
  to_label TEXT,
  from_capture_id TEXT,
  to_capture_id TEXT,
  namespace TEXT,
  kind TEXT,
  name TEXT,
  family TEXT,
  role TEXT,
  severity TEXT,
  change_type TEXT,
  health_transition TEXT,
  health_before_status TEXT,
  health_before_reason TEXT,
  health_after_status TEXT,
  health_after_reason TEXT,
  summary TEXT,
  config_changes_json TEXT NOT NULL,
  supporting_evidence_json TEXT NOT NULL,
  suppressed INTEGER DEFAULT 0,
  source_section TEXT
);

CREATE INDEX IF NOT EXISTS idx_capture_objects_filter
  ON capture_objects(provider, cluster, family, namespace, kind, name);

CREATE INDEX IF NOT EXISTS idx_capture_batches_lookup
  ON capture_batches(foundation, provider, domain, label, created_at);

CREATE INDEX IF NOT EXISTS idx_capture_batch_members_batch
  ON capture_batch_members(capture_batch_id, cluster);

CREATE INDEX IF NOT EXISTS idx_diff_details_filter
  ON diff_details(cluster, family, severity, health_transition, suppressed);

CREATE INDEX IF NOT EXISTS idx_captures_retention
  ON captures(run_type, retention_class, expires_at, is_pinned);

CREATE INDEX IF NOT EXISTS idx_captures_lookup
  ON captures(foundation, provider, cluster, label, timestamp);

CREATE INDEX IF NOT EXISTS idx_diffs_pair
  ON diffs(from_capture_id, to_capture_id);

CREATE INDEX IF NOT EXISTS idx_diff_details_query
  ON diff_details(diff_id, severity, health_transition, family, suppressed);

CREATE INDEX IF NOT EXISTS idx_diff_batches_query
  ON diff_batches(foundation, provider, from_label, to_label, created_at);

CREATE INDEX IF NOT EXISTS idx_diff_batches_pair
  ON diff_batches(from_capture_batch_id, to_capture_batch_id);

CREATE INDEX IF NOT EXISTS idx_diff_batch_members_query
  ON diff_batch_members(batch_diff_id, cluster);

CREATE INDEX IF NOT EXISTS idx_diff_items_labels
  ON diff_items(foundation, provider, from_label, to_label);

CREATE INDEX IF NOT EXISTS idx_diff_items_batch
  ON diff_items(batch_diff_id);

CREATE INDEX IF NOT EXISTS idx_diff_items_diff
  ON diff_items(diff_id);

CREATE INDEX IF NOT EXISTS idx_diff_items_cluster
  ON diff_items(cluster);

CREATE INDEX IF NOT EXISTS idx_diff_items_transition
  ON diff_items(health_transition);

CREATE INDEX IF NOT EXISTS idx_diff_items_severity
  ON diff_items(severity);

CREATE INDEX IF NOT EXISTS idx_diff_items_suppressed
  ON diff_items(suppressed);

CREATE INDEX IF NOT EXISTS idx_diff_items_object
  ON diff_items(kind, name, family);
"""


VIEWS = """
DROP VIEW IF EXISTS v_capture_batches;
CREATE VIEW v_capture_batches AS
SELECT
  capture_batch_id,
  batch_uid,
  created_at,
  foundation,
  provider,
  domain,
  label,
  run_type,
  retention_class,
  capture_count,
  failed_count,
  status,
  previous_comparable_batch_id,
  comparison_scope,
  comparison_eligible,
  auto_diff_status,
  auto_diff_batch_id,
  auto_diff_reason,
  '#' || capture_batch_id || ' | ' || substr(created_at, 1, 16) || ' | ' || foundation || ' | ' || provider || ' | ' ||
    COALESCE(label, '<no-label>') || ' | ' || capture_count || ' captures' AS display_name
FROM capture_batches;

DROP VIEW IF EXISTS v_capture_batch_members;
CREATE VIEW v_capture_batch_members AS
SELECT
  m.capture_batch_id,
  m.capture_id,
  c.timestamp,
  b.foundation,
  b.provider,
  b.domain,
  m.cluster,
  c.label,
  m.status,
  m.error
FROM capture_batch_members AS m
JOIN capture_batches AS b ON b.capture_batch_id = m.capture_batch_id
LEFT JOIN captures AS c ON c.capture_id = m.capture_id;

DROP VIEW IF EXISTS v_capture_batch_picker;
CREATE VIEW v_capture_batch_picker AS
SELECT
  capture_batch_id AS value,
  display_name AS text,
  created_at,
  foundation,
  provider,
  domain,
  label
FROM v_capture_batches;

DROP VIEW IF EXISTS v_capture_batch_lineage;
CREATE VIEW v_capture_batch_lineage AS
SELECT
  capture_batch_id,
  created_at,
  foundation,
  provider,
  domain,
  label,
  status,
  previous_comparable_batch_id,
  auto_diff_status,
  auto_diff_batch_id,
  auto_diff_reason,
  comparison_scope
FROM capture_batches;

DROP VIEW IF EXISTS v_latest_captures;
CREATE VIEW v_latest_captures AS
WITH ranked AS (
  SELECT
    c.*,
    ROW_NUMBER() OVER (
      PARTITION BY c.foundation, c.provider, c.cluster, c.label
      ORDER BY
        CASE
          WHEN c.expires_at IS NULL OR c.expires_at > datetime('now') THEN 0
          ELSE 1
        END,
        c.timestamp DESC
    ) AS rn
  FROM captures AS c
)
SELECT
  capture_id,
  timestamp,
  environment,
  foundation,
  provider,
  domain,
  cluster,
  label,
  run_type,
  retention_class,
  expires_at,
  is_pinned,
  COALESCE(json_array_length(warnings_json), 0) AS warnings_count,
  COALESCE(json_array_length(skipped_optional_resources_json), 0) AS skipped_optional_resources_count
FROM ranked
WHERE rn = 1;

DROP VIEW IF EXISTS v_current_captures;
CREATE VIEW v_current_captures AS
WITH ranked AS (
  SELECT
    c.*,
    ROW_NUMBER() OVER (
      PARTITION BY c.foundation, c.provider, c.cluster
      ORDER BY
        CASE
          WHEN c.expires_at IS NULL OR c.expires_at > datetime('now') THEN 0
          ELSE 1
        END,
        c.timestamp DESC
    ) AS rn
  FROM captures AS c
)
SELECT
  capture_id,
  timestamp,
  environment,
  foundation,
  provider,
  domain,
  cluster,
  label,
  run_type,
  retention_class,
  expires_at,
  is_pinned,
  COALESCE(json_array_length(warnings_json), 0) AS warnings_count,
  COALESCE(json_array_length(skipped_optional_resources_json), 0) AS skipped_optional_resources_count
FROM ranked
WHERE rn = 1;

DROP VIEW IF EXISTS v_diff_batch_cluster_summary;
CREATE VIEW v_diff_batch_cluster_summary AS
SELECT
  b.batch_diff_id,
  b.created_at,
  b.foundation,
  b.provider,
  b.domain,
  b.from_capture_batch_id,
  b.to_capture_batch_id,
  b.from_label,
  b.to_label,
  m.cluster,
  m.from_capture_id,
  m.to_capture_id,
  m.diff_id,
  COALESCE(CAST(json_extract(d.summary_json, '$.critical') AS INTEGER), 0) AS critical,
  COALESCE(CAST(json_extract(d.summary_json, '$.warning') AS INTEGER), 0) AS warning,
  COALESCE(CAST(json_extract(d.summary_json, '$.info') AS INTEGER), 0) AS info,
  COALESCE(CAST(json_extract(d.summary_json, '$.recovered') AS INTEGER), 0) AS recovered,
  COALESCE(CAST(json_extract(d.summary_json, '$.newly_regressed') AS INTEGER), 0) AS newly_regressed,
  COALESCE(CAST(json_extract(d.summary_json, '$.unchanged_pre_existing_issues') AS INTEGER), 0) AS unchanged_pre_existing_issues,
  (
    SELECT COUNT(*)
    FROM diff_items AS di
    WHERE di.batch_diff_id = b.batch_diff_id
      AND di.cluster = m.cluster
      AND di.suppressed = 0
  ) AS visible_item_count
FROM diff_batch_members AS m
JOIN diff_batches AS b ON b.batch_diff_id = m.batch_diff_id
JOIN diffs AS d ON d.diff_id = m.diff_id;

DROP VIEW IF EXISTS v_latest_diff_batch_cluster_summary;
CREATE VIEW v_latest_diff_batch_cluster_summary AS
SELECT
  b.batch_diff_id,
  b.created_at,
  b.foundation,
  b.provider,
  b.domain,
  b.from_capture_batch_id,
  b.to_capture_batch_id,
  b.from_label,
  b.to_label,
  m.cluster,
  m.from_capture_id,
  m.to_capture_id,
  m.diff_id,
  COALESCE(CAST(json_extract(d.summary_json, '$.critical') AS INTEGER), 0) AS critical,
  COALESCE(CAST(json_extract(d.summary_json, '$.warning') AS INTEGER), 0) AS warning,
  COALESCE(CAST(json_extract(d.summary_json, '$.info') AS INTEGER), 0) AS info,
  COALESCE(CAST(json_extract(d.summary_json, '$.recovered') AS INTEGER), 0) AS recovered,
  COALESCE(CAST(json_extract(d.summary_json, '$.newly_regressed') AS INTEGER), 0) AS newly_regressed,
  COALESCE(CAST(json_extract(d.summary_json, '$.unchanged_pre_existing_issues') AS INTEGER), 0) AS unchanged_pre_existing_issues,
  (
    SELECT COUNT(*)
    FROM diff_items AS di
    WHERE di.batch_diff_id = b.batch_diff_id
      AND di.cluster = m.cluster
      AND di.suppressed = 0
  ) AS visible_item_count,
  COALESCE(b.selection_source, 'artifacts') AS selection_source,
  COALESCE(b.selection_reason, 'artifacts:db_missing') AS selection_reason
FROM v_latest_diff_batches AS b
JOIN diff_batch_members AS m ON m.batch_diff_id = b.batch_diff_id
JOIN diffs AS d ON d.diff_id = m.diff_id;

DROP VIEW IF EXISTS v_latest_diff_batches;
CREATE VIEW v_latest_diff_batches AS
WITH batch_totals AS (
  SELECT
    b.batch_diff_id,
    b.created_at,
    b.foundation,
    b.provider,
    b.domain,
    b.from_capture_batch_id,
    b.to_capture_batch_id,
    b.from_batch_created_at,
    b.to_batch_created_at,
    b.from_label,
    b.to_label,
    b.matched_count,
    b.unmatched_from_count,
    b.unmatched_to_count,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.critical') AS INTEGER), 0)), 0) AS critical_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.warning') AS INTEGER), 0)), 0) AS warning_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.info') AS INTEGER), 0)), 0) AS info_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.recovered') AS INTEGER), 0)), 0) AS recovered_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.newly_regressed') AS INTEGER), 0)), 0) AS newly_regressed_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.unchanged_pre_existing_issues') AS INTEGER), 0)), 0) AS unchanged_pre_existing_total,
    COALESCE(b.selection_source, json_extract(b.summary_json, '$.selection_source')) AS selection_source,
    COALESCE(b.selection_reason, json_extract(b.summary_json, '$.selection_reason')) AS selection_reason
  FROM diff_batches AS b
  LEFT JOIN diff_batch_members AS m ON m.batch_diff_id = b.batch_diff_id
  LEFT JOIN diffs AS d ON d.diff_id = m.diff_id
  GROUP BY
    b.batch_diff_id,
    b.created_at,
    b.foundation,
    b.provider,
    b.domain,
    b.from_capture_batch_id,
    b.to_capture_batch_id,
    b.from_batch_created_at,
    b.to_batch_created_at,
    b.from_label,
    b.to_label,
    b.matched_count,
    b.unmatched_from_count,
    b.unmatched_to_count,
    b.summary_json
),
ranked AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY foundation, provider, COALESCE(from_capture_batch_id, -1), COALESCE(to_capture_batch_id, -1), from_label, to_label
      ORDER BY created_at DESC, batch_diff_id DESC
    ) AS rn
  FROM batch_totals
)
SELECT
  batch_diff_id,
  created_at,
  foundation,
  provider,
  domain,
  from_capture_batch_id,
  to_capture_batch_id,
  from_batch_created_at,
  to_batch_created_at,
  from_label,
  to_label,
  matched_count,
  unmatched_from_count,
  unmatched_to_count,
  critical_total,
  warning_total,
  info_total,
  recovered_total,
  newly_regressed_total,
  unchanged_pre_existing_total,
  COALESCE(selection_source, 'artifacts') AS selection_source,
  COALESCE(selection_reason, 'artifacts:db_missing') AS selection_reason
FROM ranked
WHERE rn = 1;

DROP VIEW IF EXISTS v_diff_batch_unmatched;
CREATE VIEW v_diff_batch_unmatched AS
SELECT
  u.batch_diff_id,
  b.created_at,
  b.foundation,
  b.provider,
  b.from_capture_batch_id,
  b.to_capture_batch_id,
  b.from_label,
  b.to_label,
  u.side,
  u.cluster,
  u.capture_id,
  u.label,
  u.reason
FROM diff_batch_unmatched AS u
JOIN diff_batches AS b ON b.batch_diff_id = u.batch_diff_id;

DROP VIEW IF EXISTS v_current_health_issues;
CREATE VIEW v_current_health_issues AS
SELECT
  cc.capture_id,
  cc.timestamp,
  cc.foundation,
  cc.provider,
  cc.domain,
  cc.cluster,
  cc.label,
  o.namespace,
  o.kind,
  o.name,
  o.family,
  o.plugin,
  o.role,
  o.health_status,
  o.health_reason,
  o.root_key
FROM v_current_captures AS cc
JOIN capture_objects AS o ON o.capture_id = cc.capture_id
WHERE o.health_status = 'unhealthy';

DROP VIEW IF EXISTS v_current_primary_health_issues;
CREATE VIEW v_current_primary_health_issues AS
SELECT
  capture_id,
  timestamp,
  foundation,
  provider,
  domain,
  cluster,
  label,
  namespace,
  kind,
  name,
  family,
  plugin,
  role,
  root_key,
  health_status,
  health_reason
FROM v_current_health_issues
WHERE role = 'primary'
  AND health_status = 'unhealthy';

DROP VIEW IF EXISTS v_current_supporting_health_issues;
CREATE VIEW v_current_supporting_health_issues AS
SELECT
  capture_id,
  timestamp,
  foundation,
  provider,
  domain,
  cluster,
  label,
  namespace,
  kind,
  name,
  family,
  plugin,
  role,
  root_key,
  health_status,
  health_reason
FROM v_current_health_issues
WHERE role = 'supporting'
  AND health_status = 'unhealthy';

DROP VIEW IF EXISTS v_latest_diff_batch_problem_clusters;
CREATE VIEW v_latest_diff_batch_problem_clusters AS
SELECT
  s.batch_diff_id,
  s.created_at,
  s.foundation,
  s.provider,
  s.domain,
  s.cluster,
  s.critical,
  s.warning,
  s.recovered,
  s.newly_regressed,
  s.unchanged_pre_existing_issues,
  s.selection_source,
  s.selection_reason
FROM v_latest_diff_batch_cluster_summary AS s
JOIN v_latest_diff_batches AS b
  ON b.batch_diff_id = s.batch_diff_id
WHERE s.critical > 0
   OR s.warning > 0
   OR s.unchanged_pre_existing_issues > 0
   OR b.unmatched_from_count > 0
   OR b.unmatched_to_count > 0;

DROP VIEW IF EXISTS v_diff_items;
CREATE VIEW v_diff_items AS
SELECT
  diff_item_id,
  diff_id,
  batch_diff_id,
  created_at,
  foundation,
  provider,
  domain,
  cluster,
  from_label,
  to_label,
  from_capture_id,
  to_capture_id,
  namespace,
  kind,
  name,
  family,
  role,
  severity,
  change_type,
  health_transition,
  health_before_status,
  health_before_reason,
  health_after_status,
  health_after_reason,
  summary,
  config_changes_json,
  supporting_evidence_json,
  suppressed,
  source_section
FROM diff_items;

DROP VIEW IF EXISTS v_latest_diff_items;
CREATE VIEW v_latest_diff_items AS
SELECT
  i.diff_item_id,
  i.diff_id,
  i.batch_diff_id,
  i.created_at,
  i.foundation,
  i.provider,
  i.domain,
  i.cluster,
  i.from_label,
  i.to_label,
  i.from_capture_id,
  i.to_capture_id,
  i.namespace,
  i.kind,
  i.name,
  i.family,
  i.role,
  i.severity,
  i.change_type,
  i.health_transition,
  i.health_before_status,
  i.health_before_reason,
  i.health_after_status,
  i.health_after_reason,
  i.summary,
  i.config_changes_json,
  i.supporting_evidence_json,
  i.suppressed,
  i.source_section
FROM diff_items AS i
JOIN v_latest_diff_batches AS b ON b.batch_diff_id = i.batch_diff_id;

DROP VIEW IF EXISTS v_latest_newly_regressed_items;
CREATE VIEW v_latest_newly_regressed_items AS
SELECT * FROM v_latest_diff_items
WHERE health_transition = 'newly_regressed'
  AND suppressed = 0;

DROP VIEW IF EXISTS v_latest_recovered_items;
CREATE VIEW v_latest_recovered_items AS
SELECT * FROM v_latest_diff_items
WHERE health_transition = 'recovered'
  AND suppressed = 0;

DROP VIEW IF EXISTS v_latest_pre_existing_items;
CREATE VIEW v_latest_pre_existing_items AS
SELECT * FROM v_latest_diff_items
WHERE health_transition = 'unchanged_unhealthy'
  AND (suppressed = 1 OR source_section = 'appendix');

DROP VIEW IF EXISTS v_latest_visible_diff_items;
CREATE VIEW v_latest_visible_diff_items AS
SELECT * FROM v_latest_diff_items
WHERE suppressed = 0;

DROP VIEW IF EXISTS v_latest_supporting_evidence;
CREATE VIEW v_latest_supporting_evidence AS
SELECT
  i.batch_diff_id,
  i.created_at,
  i.foundation,
  i.provider,
  i.cluster,
  i.namespace,
  i.kind,
  i.name,
  i.family,
  i.severity,
  i.health_transition,
  evidence.key AS evidence_index,
  evidence.value AS evidence_text
FROM v_latest_diff_items AS i,
     json_each(i.supporting_evidence_json) AS evidence;

DROP VIEW IF EXISTS v_latest_config_changes;
CREATE VIEW v_latest_config_changes AS
SELECT
  i.batch_diff_id,
  i.created_at,
  i.foundation,
  i.provider,
  i.cluster,
  i.namespace,
  i.kind,
  i.name,
  i.family,
  json_extract(change.value, '$.field') AS field,
  json_extract(change.value, '$.before') AS before_value,
  json_extract(change.value, '$.after') AS after_value
FROM v_latest_diff_items AS i,
     json_each(i.config_changes_json) AS change;

DROP VIEW IF EXISTS v_diff_batch_picker;
CREATE VIEW v_diff_batch_picker AS
WITH batch_totals AS (
  SELECT
    b.batch_diff_id,
    b.created_at,
    b.foundation,
    b.provider,
    b.domain,
    b.from_capture_batch_id,
    b.to_capture_batch_id,
    b.from_batch_created_at,
    b.to_batch_created_at,
    b.from_label,
    b.to_label,
    b.matched_count,
    b.unmatched_from_count,
    b.unmatched_to_count,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.critical') AS INTEGER), 0)), 0) AS critical_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.warning') AS INTEGER), 0)), 0) AS warning_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.info') AS INTEGER), 0)), 0) AS info_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.recovered') AS INTEGER), 0)), 0) AS recovered_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.newly_regressed') AS INTEGER), 0)), 0) AS newly_regressed_total,
    COALESCE(SUM(COALESCE(CAST(json_extract(d.summary_json, '$.unchanged_pre_existing_issues') AS INTEGER), 0)), 0) AS unchanged_pre_existing_total
  FROM diff_batches AS b
  LEFT JOIN diff_batch_members AS m ON m.batch_diff_id = b.batch_diff_id
  LEFT JOIN diffs AS d ON d.diff_id = m.diff_id
  GROUP BY
    b.batch_diff_id,
    b.created_at,
    b.foundation,
    b.provider,
    b.domain,
    b.from_capture_batch_id,
    b.to_capture_batch_id,
    b.from_batch_created_at,
    b.to_batch_created_at,
    b.from_label,
    b.to_label,
    b.matched_count,
    b.unmatched_from_count,
    b.unmatched_to_count
)
SELECT
  batch_diff_id,
  '#' || batch_diff_id || ' | ' || substr(created_at, 1, 16) || ' | ' || COALESCE(domain, '<no-domain>') || ' | #' ||
    COALESCE(from_capture_batch_id, 0) || ' -> #' || COALESCE(to_capture_batch_id, 0) || ' | ' ||
    from_label || ' -> ' || to_label || ' | ' || matched_count || ' matched' AS display_name,
  created_at,
  foundation,
  provider,
  domain,
  from_capture_batch_id,
  to_capture_batch_id,
  from_batch_created_at,
  to_batch_created_at,
  from_label,
  to_label,
  matched_count,
  unmatched_from_count,
  unmatched_to_count,
  critical_total,
  warning_total,
  info_total,
  recovered_total,
  newly_regressed_total,
  unchanged_pre_existing_total
FROM batch_totals;

DROP VIEW IF EXISTS v_latest_diff_batch_for_stream;
CREATE VIEW v_latest_diff_batch_for_stream AS
WITH ranked AS (
  SELECT
    batch_diff_id,
    created_at,
    foundation,
    provider,
    domain,
    from_capture_batch_id,
    to_capture_batch_id,
    from_batch_created_at,
    to_batch_created_at,
    from_label,
    to_label,
    matched_count,
    unmatched_from_count,
    unmatched_to_count,
    critical_total,
    warning_total,
    info_total,
    recovered_total,
    newly_regressed_total,
    unchanged_pre_existing_total,
    ROW_NUMBER() OVER (
      PARTITION BY foundation, provider, COALESCE(domain, '')
      ORDER BY created_at DESC, batch_diff_id DESC
    ) AS rn
  FROM v_diff_batch_picker
)
SELECT
  batch_diff_id,
  created_at,
  foundation,
  provider,
  domain,
  from_capture_batch_id,
  to_capture_batch_id,
  from_batch_created_at,
  to_batch_created_at,
  from_label,
  to_label,
  matched_count,
  unmatched_from_count,
  unmatched_to_count,
  critical_total,
  warning_total,
  info_total,
  recovered_total,
  newly_regressed_total,
  unchanged_pre_existing_total
FROM ranked
WHERE rn = 1;

DROP VIEW IF EXISTS v_diff_items_by_batch;
CREATE VIEW v_diff_items_by_batch AS
SELECT
  diff_item_id,
  diff_id,
  batch_diff_id,
  created_at,
  foundation,
  provider,
  domain,
  cluster,
  from_label,
  to_label,
  from_capture_id,
  to_capture_id,
  namespace,
  kind,
  name,
  family,
  role,
  severity,
  change_type,
  health_transition,
  health_before_status,
  health_before_reason,
  health_after_status,
  health_after_reason,
  summary,
  config_changes_json,
  supporting_evidence_json,
  suppressed,
  source_section
FROM diff_items
WHERE batch_diff_id IS NOT NULL;

DROP VIEW IF EXISTS v_snapshot_pair_summary;
CREATE VIEW v_snapshot_pair_summary AS
WITH ranked AS (
  SELECT
    batch_diff_id,
    foundation,
    provider,
    from_capture_batch_id,
    to_capture_batch_id,
    matched_count,
    unmatched_from_count,
    unmatched_to_count,
    critical_total,
    warning_total,
    info_total,
    recovered_total,
    newly_regressed_total,
    ROW_NUMBER() OVER (
      PARTITION BY foundation, provider, from_capture_batch_id, to_capture_batch_id
      ORDER BY created_at DESC, batch_diff_id DESC
    ) AS rn
  FROM v_diff_batch_picker
)
SELECT
  from_capture_batch_id,
  to_capture_batch_id,
  foundation,
  provider,
  matched_count,
  unmatched_from_count,
  unmatched_to_count,
  critical_total,
  warning_total,
  info_total,
  recovered_total,
  newly_regressed_total,
  batch_diff_id AS latest_batch_diff_id
FROM ranked
WHERE rn = 1;

DROP VIEW IF EXISTS v_active_regressions;
CREATE VIEW v_active_regressions AS
SELECT
  i.diff_item_id,
  i.diff_id,
  i.batch_diff_id,
  i.created_at,
  i.foundation,
  i.provider,
  i.domain,
  i.cluster,
  i.from_label,
  i.to_label,
  i.from_capture_id,
  i.to_capture_id,
  i.namespace,
  i.kind,
  i.name,
  i.family,
  i.role,
  i.severity,
  i.change_type,
  i.health_transition,
  i.health_before_status,
  i.health_before_reason,
  i.health_after_status,
  i.health_after_reason,
  i.summary,
  i.config_changes_json,
  i.supporting_evidence_json,
  i.suppressed,
  i.source_section
FROM diff_items AS i
JOIN v_latest_diff_batch_for_stream AS b
  ON b.batch_diff_id = i.batch_diff_id
WHERE i.health_transition = 'newly_regressed'
  AND i.suppressed = 0;
"""


@dataclass
class CleanupSelection:
    capture_batch_ids: List[int] = field(default_factory=list)
    capture_ids: List[str] = field(default_factory=list)
    diff_ids: List[int] = field(default_factory=list)
    artifact_dirs: List[Path] = field(default_factory=list)
    pinned_skipped: int = 0
    capture_object_rows: int = 0
    diff_detail_rows: int = 0
    diff_item_rows: int = 0
    health_transition_rows: int = 0
    diff_batch_rows: int = 0
    diff_batch_member_rows: int = 0
    diff_batch_unmatched_rows: int = 0
    capture_batch_rows: int = 0
    capture_batch_member_rows: int = 0

    @property
    def capture_count(self) -> int:
        return len(self.capture_ids)

    @property
    def diff_count(self) -> int:
        return len(self.diff_ids)


@dataclass
class BackfillResult:
    scanned: int = 0
    imported: int = 0
    failed: List[str] = field(default_factory=list)


class CaptureDBLoadError(RuntimeError):
    pass


def readonly_connect(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)


def init_db(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as conn:
        conn.executescript(SCHEMA)
        ensure_capture_batch_columns(conn)
        ensure_capture_columns(conn)
        ensure_diff_batch_columns(conn)
        ensure_capture_batch_backfill(conn)
        ensure_diff_items_backfill(conn)
        ensure_views(conn)


def ensure_capture_batch_columns(conn: sqlite3.Connection) -> None:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(capture_batches)")}
    if "batch_uid" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN batch_uid TEXT")
    if "domain" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN domain TEXT")
    if "run_type" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN run_type TEXT")
    if "retention_class" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN retention_class TEXT")
    if "expires_at" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN expires_at TEXT")
    if "is_pinned" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN is_pinned INTEGER DEFAULT 0")
    if "notes" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN notes TEXT")
    if "capture_count" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN capture_count INTEGER DEFAULT 0")
    if "failed_count" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN failed_count INTEGER DEFAULT 0")
    if "status" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN status TEXT")
    if "previous_comparable_batch_id" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN previous_comparable_batch_id INTEGER")
    if "comparison_scope" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN comparison_scope TEXT")
    if "comparison_eligible" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN comparison_eligible INTEGER DEFAULT 1")
    if "auto_diff_status" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN auto_diff_status TEXT")
    if "auto_diff_batch_id" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN auto_diff_batch_id INTEGER")
    if "auto_diff_reason" not in columns:
        conn.execute("ALTER TABLE capture_batches ADD COLUMN auto_diff_reason TEXT")
    conn.execute("UPDATE capture_batches SET batch_uid = COALESCE(batch_uid, 'legacy-batch-' || capture_batch_id)")
    conn.execute("UPDATE capture_batches SET run_type = COALESCE(run_type, 'manual')")
    conn.execute("UPDATE capture_batches SET retention_class = COALESCE(retention_class, 'normal')")
    conn.execute("UPDATE capture_batches SET is_pinned = COALESCE(is_pinned, 0)")
    conn.execute("UPDATE capture_batches SET capture_count = COALESCE(capture_count, 0)")
    conn.execute("UPDATE capture_batches SET failed_count = COALESCE(failed_count, 0)")
    conn.execute("UPDATE capture_batches SET status = COALESCE(status, 'unknown')")
    conn.execute("UPDATE capture_batches SET comparison_eligible = COALESCE(comparison_eligible, 1)")
    conn.execute("UPDATE capture_batches SET comparison_scope = COALESCE(comparison_scope, 'foundation+provider+domain')")


def ensure_capture_columns(conn: sqlite3.Connection) -> None:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(captures)")}
    if "foundation" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN foundation TEXT")
    if "domain" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN domain TEXT")
    if "effective_kube_context" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN effective_kube_context TEXT")
    if "remote_host" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN remote_host TEXT")
    if "run_type" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN run_type TEXT")
    if "retention_class" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN retention_class TEXT")
    if "expires_at" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN expires_at TEXT")
    if "is_pinned" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN is_pinned INTEGER DEFAULT 0")
    if "notes" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN notes TEXT")
    if "warnings_json" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN warnings_json TEXT")
    if "skipped_optional_resources_json" not in columns:
        conn.execute("ALTER TABLE captures ADD COLUMN skipped_optional_resources_json TEXT")
    conn.execute("UPDATE captures SET run_type = 'manual' WHERE run_type IS NULL")
    conn.execute("UPDATE captures SET retention_class = 'normal' WHERE retention_class IS NULL")
    conn.execute("UPDATE captures SET is_pinned = 0 WHERE is_pinned IS NULL")


def ensure_diff_batch_columns(conn: sqlite3.Connection) -> None:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(diff_batches)")}
    if "domain" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN domain TEXT")
    if "from_capture_batch_id" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN from_capture_batch_id INTEGER")
    if "to_capture_batch_id" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN to_capture_batch_id INTEGER")
    if "from_batch_created_at" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN from_batch_created_at TEXT")
    if "to_batch_created_at" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN to_batch_created_at TEXT")
    if "selection_source" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN selection_source TEXT")
    if "selection_reason" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN selection_reason TEXT")
    if "trigger_mode" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN trigger_mode TEXT")
    if "comparison_scope" not in columns:
        conn.execute("ALTER TABLE diff_batches ADD COLUMN comparison_scope TEXT")
    conn.execute(
        """
        UPDATE diff_batches
        SET selection_source = COALESCE(selection_source, json_extract(summary_json, '$.selection_source'), 'artifacts')
        """
    )
    conn.execute(
        """
        UPDATE diff_batches
        SET selection_reason = COALESCE(selection_reason, json_extract(summary_json, '$.selection_reason'), 'artifacts:db_missing')
        """
    )
    conn.execute("UPDATE diff_batches SET trigger_mode = COALESCE(trigger_mode, 'manual')")
    conn.execute("UPDATE diff_batches SET comparison_scope = COALESCE(comparison_scope, 'foundation+provider+domain')")


def ensure_views(conn: sqlite3.Connection) -> None:
    conn.executescript(VIEWS)


def ensure_capture_batch_backfill(conn: sqlite3.Connection) -> None:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(capture_batches)")}
    if not columns:
        return
    orphan_rows = conn.execute(
        """
        SELECT c.capture_id, c.timestamp, c.environment, c.foundation, c.provider, c.domain, c.cluster, c.label,
               c.run_type, c.retention_class, c.expires_at, c.is_pinned, c.notes
        FROM captures AS c
        LEFT JOIN capture_batch_members AS m ON m.capture_id = c.capture_id
        WHERE m.capture_id IS NULL
        ORDER BY c.timestamp
        """
    ).fetchall()
    for row in orphan_rows:
        foundation = row[3] or "<unknown-foundation>"
        provider = row[4]
        batch_uid = f"legacy-{row[0]}"
        cursor = conn.execute(
            """
            INSERT INTO capture_batches
            (batch_uid, created_at, environment, foundation, provider, domain, label, run_type, retention_class,
             expires_at, is_pinned, notes, capture_count, failed_count, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch_uid,
                row[1],
                row[2],
                foundation,
                provider,
                row[5],
                row[7],
                row[8] or "manual",
                row[9] or "normal",
                row[10],
                row[11] or 0,
                row[12],
                1,
                0,
                "legacy_backfill",
            ),
        )
        batch_id = int(cursor.lastrowid)
        conn.execute(
            """
            INSERT INTO capture_batch_members
            (capture_batch_id, capture_id, cluster, status, error)
            VALUES (?, ?, ?, ?, NULL)
            """,
            (batch_id, row[0], row[6], "succeeded"),
        )


def ensure_diff_items_backfill(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        INSERT INTO diff_items
        (diff_id, batch_diff_id, created_at, foundation, provider, domain, cluster, from_label, to_label,
         from_capture_id, to_capture_id, namespace, kind, name, family, role, severity, change_type,
         health_transition, health_before_status, health_before_reason, health_after_status, health_after_reason,
         summary, config_changes_json, supporting_evidence_json, suppressed, source_section)
        SELECT
          dd.diff_id,
          mb.batch_diff_id,
          COALESCE(db.created_at, d.created_at),
          tc.foundation,
          tc.provider,
          tc.domain,
          tc.cluster,
          fc.label,
          tc.label,
          d.from_capture_id,
          d.to_capture_id,
          dd.namespace,
          dd.kind,
          dd.name,
          dd.family,
          'primary',
          dd.severity,
          dd.change_type,
          dd.health_transition,
          ht.before_status,
          NULL,
          ht.after_status,
          NULL,
          dd.summary,
          dd.config_changes_json,
          dd.supporting_evidence_json,
          dd.suppressed,
          CASE WHEN dd.suppressed = 1 THEN 'appendix' ELSE 'visible' END
        FROM diff_details AS dd
        JOIN diffs AS d ON d.diff_id = dd.diff_id
        LEFT JOIN captures AS fc ON fc.capture_id = d.from_capture_id
        LEFT JOIN captures AS tc ON tc.capture_id = d.to_capture_id
        LEFT JOIN health_transitions AS ht
          ON ht.diff_id = dd.diff_id AND ht.object_key = dd.object_key
        LEFT JOIN diff_batch_members AS mb ON mb.diff_id = dd.diff_id
        LEFT JOIN diff_batches AS db ON db.batch_diff_id = mb.batch_diff_id
        WHERE NOT EXISTS (
          SELECT 1
          FROM diff_items AS di
          WHERE di.diff_id = dd.diff_id
        )
        """
    )


def create_capture_batch(
    path: Path,
    *,
    environment: str,
    foundation: str,
    provider: str,
    domain: str | None,
    label: str | None,
    run_type: str,
    retention_class: str,
    expires_at: str | None,
    is_pinned: bool,
    notes: str | None,
    created_at: str | None = None,
    status: str = "running",
    comparison_scope: str = "foundation+provider+domain",
    comparison_eligible: bool = True,
) -> CaptureBatchMeta:
    init_db(path)
    created_at = created_at or local_now().isoformat(timespec="seconds")
    batch_uid = f"{created_at}-{foundation}-{provider}-{uuid.uuid4().hex[:8]}"
    with sqlite3.connect(path) as conn:
        cursor = conn.execute(
            """
            INSERT INTO capture_batches
            (batch_uid, created_at, environment, foundation, provider, domain, label, run_type, retention_class,
             expires_at, is_pinned, notes, capture_count, failed_count, status, comparison_scope, comparison_eligible)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?)
            """,
            (
                batch_uid,
                created_at,
                environment,
                foundation,
                provider,
                domain,
                label,
                run_type,
                retention_class,
                expires_at,
                1 if is_pinned else 0,
                notes,
                status,
                comparison_scope,
                1 if comparison_eligible else 0,
            ),
        )
        batch_id = int(cursor.lastrowid)
    return CaptureBatchMeta(
        capture_batch_id=batch_id,
        batch_uid=batch_uid,
        created_at=created_at,
        environment=environment,
        foundation=foundation,
        provider=provider,
        domain=domain,
        label=label,
        run_type=run_type,
        retention_class=retention_class,
        expires_at=expires_at,
        is_pinned=is_pinned,
        notes=notes,
        capture_count=0,
        failed_count=0,
        status=status,
        comparison_scope=comparison_scope,
        comparison_eligible=comparison_eligible,
    )


def add_capture_batch_member(
    path: Path,
    *,
    capture_batch_id: int,
    cluster: str,
    capture_id: str | None,
    status: str,
    error: str | None = None,
) -> None:
    init_db(path)
    with sqlite3.connect(path) as conn:
        conn.execute(
            """
            DELETE FROM capture_batch_members
            WHERE capture_batch_id = ?
              AND cluster = ?
              AND COALESCE(capture_id, '') = COALESCE(?, '')
              AND status = ?
            """,
            (capture_batch_id, cluster, capture_id, status),
        )
        conn.execute(
            """
            INSERT INTO capture_batch_members
            (capture_batch_id, capture_id, cluster, status, error)
            VALUES (?, ?, ?, ?, ?)
            """,
            (capture_batch_id, capture_id, cluster, status, error),
        )


def finalize_capture_batch(
    path: Path,
    *,
    capture_batch_id: int,
    capture_count: int,
    failed_count: int,
    status: str,
) -> None:
    init_db(path)
    with sqlite3.connect(path) as conn:
        conn.execute(
            """
            UPDATE capture_batches
            SET capture_count = ?, failed_count = ?, status = ?
            WHERE capture_batch_id = ?
            """,
            (capture_count, failed_count, status, capture_batch_id),
        )


def get_capture_batch_status(db_path: Path, capture_batch_id: int) -> str:
    return get_capture_batch(db_path, capture_batch_id).status


def find_previous_comparable_batch(
    db_path: Path,
    current_batch_id: int,
    *,
    allow_partial_baseline: bool = False,
) -> CaptureBatchMeta | None:
    init_db(db_path)
    current = get_capture_batch(db_path, current_batch_id)
    allowed_statuses = ["ok"]
    if allow_partial_baseline:
        allowed_statuses.append("partial")
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            f"""
            SELECT *
            FROM capture_batches
            WHERE capture_batch_id != ?
              AND foundation = ?
              AND provider = ?
              AND COALESCE(domain, '') = COALESCE(?, '')
              AND created_at < ?
              AND comparison_eligible = 1
              AND status IN ({','.join('?' for _ in allowed_statuses)})
              AND (expires_at IS NULL OR expires_at > datetime('now'))
            ORDER BY created_at DESC, capture_batch_id DESC
            """,
            (
                current.capture_batch_id,
                current.foundation,
                current.provider,
                current.domain,
                current.created_at,
                *allowed_statuses,
            ),
        ).fetchall()
    if not rows:
        return None
    return capture_batch_meta_from_row(rows[0])


def mark_capture_batch_auto_diff(
    db_path: Path,
    *,
    capture_batch_id: int,
    previous_comparable_batch_id: int | None,
    auto_diff_status: str,
    auto_diff_batch_id: int | None,
    auto_diff_reason: str | None,
    comparison_scope: str = "foundation+provider+domain",
) -> None:
    init_db(db_path)
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            UPDATE capture_batches
            SET previous_comparable_batch_id = ?,
                auto_diff_status = ?,
                auto_diff_batch_id = ?,
                auto_diff_reason = ?,
                comparison_scope = ?
            WHERE capture_batch_id = ?
            """,
            (
                previous_comparable_batch_id,
                auto_diff_status,
                auto_diff_batch_id,
                auto_diff_reason,
                comparison_scope,
                capture_batch_id,
            ),
        )


def persist_capture(
    path: Path,
    meta: CaptureMeta,
    objects: Iterable[NormalizedObject],
    *,
    capture_batch_id: int | None = None,
    member_status: str | None = None,
    member_error: str | None = None,
) -> None:
    init_db(path)
    with sqlite3.connect(path) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO captures
            (capture_id, timestamp, environment, foundation, provider, domain, cluster, label, effective_kube_context, remote_host, run_type, retention_class, expires_at, is_pinned, notes, warnings_json, skipped_optional_resources_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                meta.capture_id,
                meta.timestamp,
                meta.environment,
                meta.foundation,
                meta.provider,
                meta.domain,
                meta.cluster,
                meta.label,
                meta.effective_kube_context,
                meta.remote_host,
                meta.run_type,
                meta.retention_class,
                meta.expires_at,
                1 if meta.is_pinned else 0,
                meta.notes,
                json.dumps(meta.warnings, sort_keys=True),
                json.dumps(meta.skipped_optional_resources, sort_keys=True),
            ),
        )
        if capture_batch_id is not None:
            conn.execute(
                """
                DELETE FROM capture_batch_members
                WHERE capture_batch_id = ?
                  AND capture_id = ?
                """,
                (capture_batch_id, meta.capture_id),
            )
            conn.execute(
                """
                INSERT INTO capture_batch_members
                (capture_batch_id, capture_id, cluster, status, error)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    capture_batch_id,
                    meta.capture_id,
                    meta.cluster,
                    member_status or "succeeded",
                    member_error,
                ),
            )
        for obj in objects:
            conn.execute(
                """
                INSERT OR REPLACE INTO capture_objects VALUES
                (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    meta.capture_id,
                    obj.key(),
                    obj.ref.provider,
                    obj.ref.cluster,
                    obj.ref.namespace,
                    obj.ref.kind,
                    obj.ref.name,
                    obj.family,
                    obj.plugin,
                    obj.role.value,
                    obj.root_key(),
                    obj.health.status.value,
                    obj.health.reason,
                    json.dumps(obj.config, sort_keys=True),
                    json.dumps(obj.evidence, sort_keys=True),
                ),
            )


def persist_diff(path: Path, result: DiffResult) -> int:
    init_db(path)
    with sqlite3.connect(path) as conn:
        diff_id, created_at = _persist_diff_conn(conn, result)
        _persist_diff_items_conn(conn, diff_id=diff_id, batch_diff_id=None, created_at=created_at, result=result)
        conn.commit()
        return diff_id


def persist_diff_batch(path: Path, batch) -> int:
    init_db(path)
    with sqlite3.connect(path) as conn:
        member_summaries = []
        member_rows = []
        for result in batch.matched:
            diff_id, diff_created_at = _persist_diff_conn(conn, result)
            member_rows.append((result, diff_id, diff_created_at))
            member_summaries.append(
                {
                    "cluster": result.to_capture.cluster,
                    "from_capture_id": result.from_capture.capture_id,
                    "to_capture_id": result.to_capture.capture_id,
                    "summary": summarize_diff(result),
                }
            )

        batch_summary = {
            "selection_source": getattr(batch, "selection_source", "artifacts"),
            "selection_reason": getattr(batch, "selection_reason", "artifacts:db_missing"),
            "matched": member_summaries,
            "unmatched_from": [meta.capture_id for meta in batch.unmatched_from],
            "unmatched_to": [meta.capture_id for meta in batch.unmatched_to],
        }
        cursor = conn.execute(
            """
            INSERT INTO diff_batches
            (foundation, provider, domain, from_capture_batch_id, to_capture_batch_id, from_batch_created_at, to_batch_created_at,
             from_label, to_label, matched_count, unmatched_from_count, unmatched_to_count, summary_json, selection_source, selection_reason, trigger_mode, comparison_scope)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch.foundation,
                batch.provider,
                getattr(batch, "domain", None),
                getattr(batch, "from_capture_batch_id", None),
                getattr(batch, "to_capture_batch_id", None),
                getattr(batch, "from_batch_created_at", None),
                getattr(batch, "to_batch_created_at", None),
                batch.from_label,
                batch.to_label,
                len(batch.matched),
                len(batch.unmatched_from),
                len(batch.unmatched_to),
                json.dumps(batch_summary, sort_keys=True),
                getattr(batch, "selection_source", "artifacts"),
                getattr(batch, "selection_reason", "artifacts:db_missing"),
                getattr(batch, "trigger_mode", "manual"),
                getattr(batch, "comparison_scope", "foundation+provider+domain"),
            ),
        )
        batch_diff_id = int(cursor.lastrowid)
        batch_created_at = str(
            conn.execute("SELECT created_at FROM diff_batches WHERE batch_diff_id = ?", (batch_diff_id,)).fetchone()[0]
        )
        for result, diff_id, _diff_created_at in member_rows:
            conn.execute(
                "INSERT INTO diff_batch_members VALUES (?, ?, ?, ?, ?)",
                (
                    batch_diff_id,
                    diff_id,
                    result.to_capture.cluster,
                    result.from_capture.capture_id,
                    result.to_capture.capture_id,
                ),
            )
            _persist_diff_items_conn(
                conn,
                diff_id=diff_id,
                batch_diff_id=batch_diff_id,
                created_at=batch_created_at,
                result=result,
            )
        for meta in batch.unmatched_from:
            conn.execute(
                "INSERT INTO diff_batch_unmatched VALUES (?, ?, ?, ?, ?, ?)",
                (batch_diff_id, "from", meta.capture_id, meta.cluster, meta.label, f"Missing {batch.to_label} capture"),
            )
        for meta in batch.unmatched_to:
            conn.execute(
                "INSERT INTO diff_batch_unmatched VALUES (?, ?, ?, ?, ?, ?)",
                (batch_diff_id, "to", meta.capture_id, meta.cluster, meta.label, f"Missing {batch.from_label} capture"),
            )
        conn.commit()
        return batch_diff_id


def backfill_captures_from_artifacts(
    *,
    out_dir: Path,
    db_path: Path,
    list_captures_fn,
    load_capture_fn,
) -> BackfillResult:
    result = BackfillResult()
    for meta in list_captures_fn(out_dir):
        result.scanned += 1
        try:
            loaded_meta, objects = load_capture_fn(out_dir, meta.capture_id)
            persist_capture(db_path, loaded_meta, objects)
            result.imported += 1
        except (FileNotFoundError, json.JSONDecodeError, ValueError) as exc:
            result.failed.append(f"{meta.capture_id}: {exc}")
    return result


def capture_batch_meta_from_row(row) -> CaptureBatchMeta:
    def value(name: str, default=None):
        try:
            return row[name]
        except (IndexError, KeyError):
            return default

    return CaptureBatchMeta(
        capture_batch_id=int(value("capture_batch_id")),
        batch_uid=value("batch_uid", f"legacy-batch-{value('capture_batch_id')}"),
        created_at=value("created_at", ""),
        environment=value("environment", ""),
        foundation=value("foundation", ""),
        provider=value("provider", ""),
        domain=value("domain"),
        label=value("label"),
        run_type=value("run_type", "manual") or "manual",
        retention_class=value("retention_class", "normal") or "normal",
        expires_at=value("expires_at"),
        is_pinned=bool(value("is_pinned", 0)),
        notes=value("notes"),
        capture_count=int(value("capture_count", 0) or 0),
        failed_count=int(value("failed_count", 0) or 0),
        status=value("status", "unknown") or "unknown",
        previous_comparable_batch_id=value("previous_comparable_batch_id"),
        comparison_scope=value("comparison_scope", "foundation+provider+domain"),
        comparison_eligible=bool(value("comparison_eligible", 1)) if value("comparison_eligible", 1) is not None else True,
        auto_diff_status=value("auto_diff_status"),
        auto_diff_batch_id=value("auto_diff_batch_id"),
        auto_diff_reason=value("auto_diff_reason"),
    )


def get_capture_batch(db_path: Path, capture_batch_id: int) -> CaptureBatchMeta:
    if not db_path.exists():
        raise CaptureDBLoadError(f"Capture batch '{capture_batch_id}' not found in DB")
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            "SELECT * FROM capture_batches WHERE capture_batch_id = ?",
            (capture_batch_id,),
        ).fetchone()
    if row is None:
        raise CaptureDBLoadError(f"Capture batch '{capture_batch_id}' not found in DB")
    return capture_batch_meta_from_row(row)


def list_capture_batches(
    db_path: Path,
    *,
    foundation: str | None = None,
    domain: str | None = None,
    provider: str | None = None,
    run_type: str | None = None,
    status: str | None = None,
    limit: int = 20,
    all_rows: bool = False,
) -> List[CaptureBatchMeta]:
    if not db_path.exists():
        return []
    try:
        init_db(db_path)
    except sqlite3.Error:
        pass
    query = ["SELECT * FROM capture_batches WHERE 1=1"]
    params: list[object] = []
    if foundation:
        query.append("AND foundation = ?")
        params.append(foundation)
    if domain:
        query.append("AND COALESCE(domain, '') = COALESCE(?, '')")
        params.append(domain)
    if provider:
        query.append("AND provider = ?")
        params.append(provider)
    if run_type:
        query.append("AND run_type = ?")
        params.append(run_type)
    if status:
        query.append("AND status = ?")
        params.append(status)
    query.append("ORDER BY created_at DESC, capture_batch_id DESC")
    if not all_rows:
        query.append("LIMIT ?")
        params.append(limit)
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(" ".join(query), params).fetchall()
    return [capture_batch_meta_from_row(row) for row in rows]


def list_captures_from_db(
    db_path: Path,
    *,
    foundation: str | None = None,
    domain: str | None = None,
    provider: str | None = None,
    capture_batch_id: int | None = None,
    cluster: str | None = None,
    label: str | None = None,
    limit: int = 20,
    all_rows: bool = False,
) -> List[Dict[str, Any]]:
    if not db_path.exists():
        return []
    try:
        init_db(db_path)
    except sqlite3.Error:
        pass
    query = [
        """
        SELECT
          c.capture_id,
          c.timestamp,
          c.environment,
          c.foundation,
          c.provider,
          c.domain,
          c.cluster,
          c.label,
          c.run_type,
          c.retention_class,
          c.expires_at,
          c.is_pinned,
          c.warnings_json,
          c.skipped_optional_resources_json,
          m.capture_batch_id
        FROM captures AS c
        LEFT JOIN capture_batch_members AS m ON m.capture_id = c.capture_id
        WHERE 1=1
        """
    ]
    params: list[object] = []
    if foundation:
        query.append("AND c.foundation = ?")
        params.append(foundation)
    if domain:
        query.append("AND COALESCE(c.domain, '') = COALESCE(?, '')")
        params.append(domain)
    if provider:
        query.append("AND c.provider = ?")
        params.append(provider)
    if capture_batch_id is not None:
        query.append("AND m.capture_batch_id = ?")
        params.append(capture_batch_id)
    if cluster:
        query.append("AND c.cluster = ?")
        params.append(cluster)
    if label:
        query.append("AND c.label = ?")
        params.append(label)
    query.append("ORDER BY c.timestamp DESC, c.capture_id DESC")
    if not all_rows:
        query.append("LIMIT ?")
        params.append(limit)
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(" ".join(query), params).fetchall()
    return [dict(row) for row in rows]


def list_diff_batches(
    db_path: Path,
    *,
    foundation: str | None = None,
    domain: str | None = None,
    provider: str | None = None,
    trigger_mode: str | None = None,
    from_batch_id: int | None = None,
    to_batch_id: int | None = None,
    limit: int = 20,
    all_rows: bool = False,
) -> List[Dict[str, Any]]:
    if not db_path.exists():
        return []
    try:
        init_db(db_path)
    except sqlite3.Error:
        pass
    query = [
        """
        SELECT
          p.batch_diff_id,
          p.created_at,
          p.foundation,
          p.domain,
          p.provider,
          p.from_capture_batch_id,
          p.to_capture_batch_id,
          p.matched_count,
          p.critical_total,
          p.warning_total,
          p.info_total,
          p.recovered_total,
          p.from_label,
          p.to_label,
          COALESCE(b.trigger_mode, 'manual') AS trigger_mode
        FROM v_diff_batch_picker AS p
        JOIN diff_batches AS b ON b.batch_diff_id = p.batch_diff_id
        WHERE 1=1
        """
    ]
    params: list[object] = []
    if foundation:
        query.append("AND p.foundation = ?")
        params.append(foundation)
    if domain:
        query.append("AND COALESCE(p.domain, '') = COALESCE(?, '')")
        params.append(domain)
    if provider:
        query.append("AND p.provider = ?")
        params.append(provider)
    if trigger_mode:
        query.append("AND COALESCE(b.trigger_mode, 'manual') = ?")
        params.append(trigger_mode)
    if from_batch_id is not None:
        query.append("AND p.from_capture_batch_id = ?")
        params.append(from_batch_id)
    if to_batch_id is not None:
        query.append("AND p.to_capture_batch_id = ?")
        params.append(to_batch_id)
    query.append("ORDER BY p.created_at DESC, p.batch_diff_id DESC")
    if not all_rows:
        query.append("LIMIT ?")
        params.append(limit)
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(" ".join(query), params).fetchall()
    return [dict(row) for row in rows]


def get_capture_meta(db_path: Path, capture_id: str) -> CaptureMeta:
    if not db_path.exists():
        raise CaptureDBLoadError(f"Capture '{capture_id}' not found in DB")
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            "SELECT * FROM captures WHERE capture_id = ?",
            (capture_id,),
        ).fetchone()
    if row is None:
        raise CaptureDBLoadError(f"Capture '{capture_id}' not found in DB")
    return capture_meta_from_row(row)


def get_capture_batch_member_capture(
    db_path: Path,
    *,
    capture_batch_id: int,
    cluster: str,
) -> CaptureMeta:
    if not db_path.exists():
        raise CaptureDBLoadError(
            f"Capture for snapshot '{capture_batch_id}' and cluster '{cluster}' not found in DB"
        )
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            """
            SELECT c.*
            FROM capture_batch_members AS m
            JOIN captures AS c ON c.capture_id = m.capture_id
            WHERE m.capture_batch_id = ?
              AND m.cluster = ?
              AND m.status = 'succeeded'
              AND m.capture_id IS NOT NULL
            ORDER BY c.timestamp DESC, c.capture_id DESC
            LIMIT 1
            """,
            (capture_batch_id, cluster),
        ).fetchone()
    if row is None:
        raise CaptureDBLoadError(
            f"Capture for snapshot '{capture_batch_id}' and cluster '{cluster}' not found in DB"
        )
    return capture_meta_from_row(row)


def capture_batch_id_for_capture(db_path: Path, capture_id: str) -> int | None:
    if not db_path.exists():
        return None
    with readonly_connect(db_path) as conn:
        row = conn.execute(
            """
            SELECT capture_batch_id
            FROM capture_batch_members
            WHERE capture_id = ?
            ORDER BY capture_batch_id DESC
            LIMIT 1
            """,
            (capture_id,),
        ).fetchone()
    return int(row[0]) if row and row[0] is not None else None


def get_persisted_diff_batch(db_path: Path, batch_diff_id: int) -> Dict[str, Any]:
    if not db_path.exists():
        raise CaptureDBLoadError(f"Diff batch '{batch_diff_id}' not found in DB")
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        batch_row = conn.execute(
            "SELECT * FROM v_diff_batch_picker WHERE batch_diff_id = ?",
            (batch_diff_id,),
        ).fetchone()
        if batch_row is None:
            raise CaptureDBLoadError(f"Diff batch '{batch_diff_id}' not found in DB")
        cluster_rows = conn.execute(
            """
            SELECT *
            FROM v_diff_batch_cluster_summary
            WHERE batch_diff_id = ?
            ORDER BY
              CASE
                WHEN critical > 0 THEN 1
                WHEN warning > 0 THEN 2
                ELSE 3
              END,
              cluster
            """,
            (batch_diff_id,),
        ).fetchall()
        item_rows = conn.execute(
            """
            SELECT *
            FROM v_diff_items_by_batch
            WHERE batch_diff_id = ?
            ORDER BY
              CASE severity
                WHEN 'critical' THEN 1
                WHEN 'warning' THEN 2
                ELSE 3
              END,
              cluster,
              namespace,
              kind,
              name
            """,
            (batch_diff_id,),
        ).fetchall()
        unmatched_rows = conn.execute(
            """
            SELECT
              u.batch_diff_id,
              b.created_at,
              b.foundation,
              b.provider,
              b.from_label,
              b.to_label,
              u.side,
              u.cluster,
              u.capture_id,
              u.label,
              u.reason
            FROM diff_batch_unmatched AS u
            JOIN diff_batches AS b ON b.batch_diff_id = u.batch_diff_id
            WHERE u.batch_diff_id = ?
            ORDER BY u.side, u.cluster
            """,
            (batch_diff_id,),
        ).fetchall()
    return {
        "batch": dict(batch_row),
        "clusters": [dict(row) for row in cluster_rows],
        "items": [dict(row) for row in item_rows],
        "unmatched": [dict(row) for row in unmatched_rows],
    }


def latest_capture_batch_for_label(
    *,
    db_path: Path,
    foundation: str,
    provider: str,
    label: str,
    domain: str | None = None,
) -> CaptureBatchMeta | None:
    if not db_path.exists():
        return None
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        query = """
            SELECT *
            FROM capture_batches
            WHERE foundation = ? AND provider = ? AND label = ?
        """
        params: list[object] = [foundation, provider, label]
        if domain is not None:
            query += " AND COALESCE(domain, '') = COALESCE(?, '')"
            params.append(domain)
        query += """
            ORDER BY
              CASE
                WHEN expires_at IS NULL OR expires_at > datetime('now') THEN 0
                ELSE 1
              END,
              created_at DESC,
              capture_batch_id DESC
            LIMIT 1
        """
        row = conn.execute(query, params).fetchone()
    return capture_batch_meta_from_row(row) if row is not None else None


def capture_batch_capture_metas(
    *,
    db_path: Path,
    capture_batch_id: int,
) -> List[CaptureMeta]:
    if not db_path.exists():
        return []
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT c.*
            FROM capture_batch_members AS m
            JOIN captures AS c ON c.capture_id = m.capture_id
            WHERE m.capture_batch_id = ?
              AND m.status = 'succeeded'
              AND m.capture_id IS NOT NULL
            ORDER BY c.cluster, c.timestamp
            """,
            (capture_batch_id,),
        ).fetchall()
    return [capture_meta_from_row(row) for row in rows]


def latest_captures_by_cluster(
    *,
    db_path: Path,
    foundation: str,
    provider: str,
    label: str,
) -> List[CaptureMeta]:
    if not db_path.exists():
        return []
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT *
            FROM captures
            WHERE foundation = ? AND provider = ? AND label = ?
            """,
            (foundation, provider, label),
        ).fetchall()
    metas = [capture_meta_from_row(row) for row in rows]
    if not metas:
        return []
    now = local_now()
    candidates = [meta for meta in metas if not meta.expires_at or parse_timestamp(meta.expires_at) > now]
    if not candidates:
        candidates = metas
    latest: dict[str, CaptureMeta] = {}
    for meta in candidates:
        current = latest.get(meta.cluster)
        if current is None or parse_timestamp(meta.timestamp) > parse_timestamp(current.timestamp):
            latest[meta.cluster] = meta
    return [latest[cluster] for cluster in sorted(latest)]


def _persist_diff_conn(conn: sqlite3.Connection, result: DiffResult) -> tuple[int, str]:
    cursor = conn.execute(
        "INSERT INTO diffs(from_capture_id, to_capture_id, summary_json) VALUES (?, ?, ?)",
        (
            result.from_capture.capture_id,
            result.to_capture.capture_id,
            json.dumps(summarize_diff(result), sort_keys=True),
        ),
    )
    diff_id = int(cursor.lastrowid)
    created_at = str(conn.execute("SELECT created_at FROM diffs WHERE diff_id = ?", (diff_id,)).fetchone()[0])
    for item in result.items + result.appendix:
        conn.execute(
            """
            INSERT INTO diff_details VALUES
            (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                diff_id,
                item.ref.key(),
                item.ref.provider,
                item.ref.cluster,
                item.ref.namespace,
                item.ref.kind,
                item.ref.name,
                item.family,
                item.change_type,
                item.severity.value,
                item.health_transition.value,
                item.summary,
                json.dumps([c.__dict__ for c in item.config_changes], sort_keys=True),
                json.dumps(item.supporting_evidence, sort_keys=True),
                1 if item.suppressed else 0,
            ),
        )
        before = item.health_before.status.value if item.health_before else None
        after = item.health_after.status.value if item.health_after else None
        conn.execute(
            "INSERT INTO health_transitions VALUES (?, ?, ?, ?, ?, ?)",
            (diff_id, item.ref.key(), before, after, item.health_transition.value, item.severity.value),
        )
    return diff_id, created_at


def _persist_diff_items_conn(
    conn: sqlite3.Connection,
    *,
    diff_id: int,
    batch_diff_id: int | None,
    created_at: str,
    result: DiffResult,
) -> None:
    conn.execute("DELETE FROM diff_items WHERE diff_id = ?", (diff_id,))
    foundation = result.to_capture.foundation or result.from_capture.foundation
    provider = result.to_capture.provider
    domain = result.to_capture.domain or result.from_capture.domain
    cluster = result.to_capture.cluster
    from_label = result.from_capture.label
    to_label = result.to_capture.label
    from_capture_id = result.from_capture.capture_id
    to_capture_id = result.to_capture.capture_id
    for item, source_section in [(item, "visible") for item in result.items] + [
        (item, "appendix") for item in result.appendix
    ]:
        before_status = item.health_before.status.value if item.health_before else None
        before_reason = item.health_before.reason if item.health_before else None
        after_status = item.health_after.status.value if item.health_after else None
        after_reason = item.health_after.reason if item.health_after else None
        conn.execute(
            """
            INSERT INTO diff_items
            (diff_id, batch_diff_id, created_at, foundation, provider, domain, cluster, from_label, to_label,
             from_capture_id, to_capture_id, namespace, kind, name, family, role, severity, change_type,
             health_transition, health_before_status, health_before_reason, health_after_status, health_after_reason,
             summary, config_changes_json, supporting_evidence_json, suppressed, source_section)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                diff_id,
                batch_diff_id,
                created_at,
                foundation,
                provider,
                domain,
                cluster,
                from_label,
                to_label,
                from_capture_id,
                to_capture_id,
                item.ref.namespace,
                item.ref.kind,
                item.ref.name,
                item.family,
                item.role,
                item.severity.value,
                item.change_type,
                item.health_transition.value,
                before_status,
                before_reason,
                after_status,
                after_reason,
                item.summary,
                json.dumps([c.__dict__ for c in item.config_changes], sort_keys=True),
                json.dumps(item.supporting_evidence, sort_keys=True),
                1 if source_section == "appendix" or item.suppressed else 0,
                source_section,
            ),
        )


def capture_meta_from_row(row) -> CaptureMeta:
    return CaptureMeta(
        capture_id=row["capture_id"],
        timestamp=row["timestamp"],
        environment=row["environment"],
        foundation=row["foundation"],
        provider=row["provider"],
        cluster=row["cluster"],
        domain=row["domain"],
        label=row["label"],
        effective_kube_context=row["effective_kube_context"],
        remote_host=row["remote_host"],
        run_type=row["run_type"] or "manual",
        retention_class=row["retention_class"] or "normal",
        expires_at=row["expires_at"],
        is_pinned=bool(row["is_pinned"]),
        notes=row["notes"],
        warnings=json.loads(row["warnings_json"] or "[]"),
        skipped_optional_resources=json.loads(row["skipped_optional_resources_json"] or "[]"),
    )


def validate_capture_payload_in_db(db_path: Path, capture_id: str) -> bool:
    exists, object_count = capture_payload_status_in_db(db_path, capture_id)
    return exists and object_count > 0


def capture_payload_status_in_db(db_path: Path, capture_id: str) -> tuple[bool, int]:
    if not db_path.exists():
        return False, 0
    with readonly_connect(db_path) as conn:
        row = conn.execute(
            "SELECT COUNT(*) FROM captures WHERE capture_id = ?",
            (capture_id,),
        ).fetchone()
        exists = bool(row and int(row[0]) > 0)
        if not exists:
            return False, 0
        object_count = int(
            conn.execute(
                "SELECT COUNT(*) FROM capture_objects WHERE capture_id = ?",
                (capture_id,),
            ).fetchone()[0]
        )
    return True, object_count


def load_capture_from_db(db_path: Path, capture_id: str) -> tuple[CaptureMeta, list[NormalizedObject]]:
    exists, object_count = capture_payload_status_in_db(db_path, capture_id)
    if not exists:
        raise CaptureDBLoadError(f"Capture '{capture_id}' not found in DB")
    if object_count <= 0:
        raise CaptureDBLoadError(
            f"Capture '{capture_id}' exists in captures but has no capture_objects; cannot diff from DB"
        )
    with readonly_connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        meta_row = conn.execute(
            "SELECT * FROM captures WHERE capture_id = ?",
            (capture_id,),
        ).fetchone()
        object_rows = conn.execute(
            """
            SELECT object_key, provider, cluster, namespace, kind, name, family, plugin, role, root_key,
                   health_status, health_reason, config_json, evidence_json
            FROM capture_objects
            WHERE capture_id = ?
            ORDER BY namespace, kind, name
            """,
            (capture_id,),
        ).fetchall()
    if meta_row is None:
        raise CaptureDBLoadError(f"Capture '{capture_id}' not found in DB")
    meta = capture_meta_from_row(meta_row)
    objects = [_normalized_object_from_row(row) for row in object_rows]
    return meta, objects


def _normalized_object_from_row(row: sqlite3.Row) -> NormalizedObject:
    ref = ObjectRef(
        provider=row["provider"],
        cluster=row["cluster"],
        namespace=row["namespace"],
        kind=row["kind"],
        name=row["name"],
    )
    root_ref = _parse_object_key(row["root_key"]) if row["root_key"] and row["root_key"] != ref.key() else None
    try:
        role = ReportingRole(row["role"])
    except ValueError:
        role = ReportingRole.PRIMARY
    try:
        health_status = HealthStatus(row["health_status"] or "unknown")
    except ValueError:
        health_status = HealthStatus.UNKNOWN
    return NormalizedObject(
        ref=ref,
        plugin=row["plugin"],
        role=role,
        family=row["family"],
        root_ref=root_ref,
        owner_chain=[],
        config=json.loads(row["config_json"] or "{}"),
        health=Health(
            status=health_status,
            reason=row["health_reason"] or "",
            evidence=[],
        ),
        evidence=json.loads(row["evidence_json"] or "{}"),
        raw_fingerprint=None,
    )


def _parse_object_key(key: str | None) -> ObjectRef | None:
    if not key:
        return None
    parts = key.split("/", 4)
    if len(parts) != 5:
        return None
    provider, cluster, namespace, kind, name = parts
    return ObjectRef(
        provider=provider,
        cluster=cluster,
        namespace=namespace or None,
        kind=kind,
        name=name,
    )


def select_cleanup(
    *,
    db_path: Path,
    out_dir: Path,
    expired: bool = False,
    older_than: str | None = None,
    run_type: str | None = None,
    retention_class: str | None = None,
    orphan_artifacts: bool = False,
) -> CleanupSelection:
    if orphan_artifacts:
        return select_orphan_artifacts(db_path=db_path, out_dir=out_dir)

    if not db_path.exists():
        return CleanupSelection()

    if not expired and older_than is None and run_type is None and retention_class is None:
        expired = True

    init_db(db_path)
    older_than_delta = parse_age_spec(older_than) if older_than else None
    now = local_now()
    selection = CleanupSelection()
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT capture_id, timestamp, expires_at, is_pinned, run_type, retention_class FROM captures"
        ).fetchall()
        for row in rows:
            if run_type and row["run_type"] != run_type:
                continue
            if retention_class and row["retention_class"] != retention_class:
                continue
            if not should_select_capture(
                timestamp=row["timestamp"],
                expires_at=row["expires_at"],
                now=now,
                expired=expired,
                older_than_delta=older_than_delta,
            ):
                continue
            if row["is_pinned"]:
                selection.pinned_skipped += 1
                continue
            selection.capture_ids.append(row["capture_id"])

        if not selection.capture_ids:
            return selection

        placeholders = ",".join("?" for _ in selection.capture_ids)
        selection.capture_ids.sort()
        selection.diff_ids = [
            int(row[0])
            for row in conn.execute(
                f"""
                SELECT diff_id
                FROM diffs
                WHERE from_capture_id IN ({placeholders}) OR to_capture_id IN ({placeholders})
                """,
                selection.capture_ids + selection.capture_ids,
            ).fetchall()
        ]
        selection.capture_object_rows = int(
            conn.execute(
                f"SELECT COUNT(*) FROM capture_objects WHERE capture_id IN ({placeholders})",
                selection.capture_ids,
            ).fetchone()[0]
        )
        batch_ids = set()
        if selection.diff_ids:
            diff_placeholders = ",".join("?" for _ in selection.diff_ids)
            selection.diff_detail_rows = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM diff_details WHERE diff_id IN ({diff_placeholders})",
                    selection.diff_ids,
                ).fetchone()[0]
            )
            selection.diff_item_rows = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM diff_items WHERE diff_id IN ({diff_placeholders})",
                    selection.diff_ids,
                ).fetchone()[0]
            )
            selection.health_transition_rows = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM health_transitions WHERE diff_id IN ({diff_placeholders})",
                    selection.diff_ids,
                ).fetchone()[0]
            )
            batch_ids.update(
                int(row[0])
                for row in conn.execute(
                    f"SELECT DISTINCT batch_diff_id FROM diff_batch_members WHERE diff_id IN ({diff_placeholders})",
                    selection.diff_ids,
                ).fetchall()
            )
        batch_ids.update(
            int(row[0])
            for row in conn.execute(
                f"SELECT DISTINCT batch_diff_id FROM diff_batch_unmatched WHERE capture_id IN ({placeholders})",
                selection.capture_ids,
            ).fetchall()
        )
        if batch_ids:
            batch_ids_list = sorted(batch_ids)
            batch_placeholders = ",".join("?" for _ in batch_ids_list)
            selection.diff_batch_rows = len(batch_ids_list)
            selection.diff_batch_member_rows = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM diff_batch_members WHERE batch_diff_id IN ({batch_placeholders})",
                    batch_ids_list,
                ).fetchone()[0]
            )

        capture_batch_ids = {
            int(row[0])
            for row in conn.execute(
                f"SELECT DISTINCT capture_batch_id FROM capture_batch_members WHERE capture_id IN ({placeholders})",
                selection.capture_ids,
            ).fetchall()
        }
        if capture_batch_ids:
            capture_batch_id_list = sorted(capture_batch_ids)
            batch_placeholders = ",".join("?" for _ in capture_batch_id_list)
            selection.capture_batch_ids = capture_batch_id_list
            selection.capture_batch_rows = len(capture_batch_id_list)
            selection.capture_batch_member_rows = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM capture_batch_members WHERE capture_batch_id IN ({batch_placeholders})",
                    capture_batch_id_list,
                ).fetchone()[0]
            )
        if batch_ids:
            selection.diff_batch_unmatched_rows = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM diff_batch_unmatched WHERE batch_diff_id IN ({','.join('?' for _ in sorted(batch_ids))})",
                    batch_ids_list,
                ).fetchone()[0]
            )

    selection.artifact_dirs = [
        out_dir / "captures" / capture_id
        for capture_id in selection.capture_ids
        if (out_dir / "captures" / capture_id).exists()
    ]
    return selection


def delete_cleanup(
    *,
    db_path: Path,
    selection: CleanupSelection,
    delete_artifacts: bool = False,
) -> None:
    if db_path.exists() and (selection.capture_ids or selection.diff_ids):
        init_db(db_path)
        with sqlite3.connect(db_path) as conn:
            batch_ids = []
            if selection.capture_ids:
                capture_placeholders = ",".join("?" for _ in selection.capture_ids)
                batch_ids.extend(
                    int(row[0])
                    for row in conn.execute(
                        f"SELECT DISTINCT batch_diff_id FROM diff_batch_unmatched WHERE capture_id IN ({capture_placeholders})",
                        selection.capture_ids,
                    ).fetchall()
                )
            if selection.diff_ids:
                diff_placeholders = ",".join("?" for _ in selection.diff_ids)
                batch_ids.extend(
                    int(row[0])
                    for row in conn.execute(
                        f"SELECT DISTINCT batch_diff_id FROM diff_batch_members WHERE diff_id IN ({diff_placeholders})",
                        selection.diff_ids,
                    ).fetchall()
                )
            batch_ids = sorted(set(batch_ids))
            if batch_ids:
                batch_placeholders = ",".join("?" for _ in batch_ids)
                conn.execute(
                    f"DELETE FROM diff_batch_members WHERE batch_diff_id IN ({batch_placeholders})",
                    batch_ids,
                )
                conn.execute(
                    f"DELETE FROM diff_batch_unmatched WHERE batch_diff_id IN ({batch_placeholders})",
                    batch_ids,
                )
                conn.execute(
                    f"DELETE FROM diff_batches WHERE batch_diff_id IN ({batch_placeholders})",
                    batch_ids,
                )
            if selection.diff_ids:
                diff_placeholders = ",".join("?" for _ in selection.diff_ids)
                conn.execute(
                    f"DELETE FROM diff_items WHERE diff_id IN ({diff_placeholders})",
                    selection.diff_ids,
                )
                conn.execute(
                    f"DELETE FROM health_transitions WHERE diff_id IN ({diff_placeholders})",
                    selection.diff_ids,
                )
                conn.execute(
                    f"DELETE FROM diff_details WHERE diff_id IN ({diff_placeholders})",
                    selection.diff_ids,
                )
                conn.execute(
                    f"DELETE FROM diffs WHERE diff_id IN ({diff_placeholders})",
                    selection.diff_ids,
                )
            if selection.capture_ids:
                capture_placeholders = ",".join("?" for _ in selection.capture_ids)
                capture_batch_ids = [
                    int(row[0])
                    for row in conn.execute(
                        f"SELECT DISTINCT capture_batch_id FROM capture_batch_members WHERE capture_id IN ({capture_placeholders})",
                        selection.capture_ids,
                    ).fetchall()
                ]
                conn.execute(
                    f"DELETE FROM capture_objects WHERE capture_id IN ({capture_placeholders})",
                    selection.capture_ids,
                )
                conn.execute(
                    f"DELETE FROM captures WHERE capture_id IN ({capture_placeholders})",
                    selection.capture_ids,
                )
                if capture_batch_ids:
                    batch_placeholders = ",".join("?" for _ in capture_batch_ids)
                    conn.execute(
                        f"DELETE FROM capture_batch_members WHERE capture_id IN ({capture_placeholders})",
                        selection.capture_ids,
                    )
                    empty_batch_ids = [
                        int(row[0])
                        for row in conn.execute(
                            f"""
                            SELECT b.capture_batch_id
                            FROM capture_batches AS b
                            LEFT JOIN capture_batch_members AS m
                              ON m.capture_batch_id = b.capture_batch_id
                            WHERE b.capture_batch_id IN ({batch_placeholders})
                            GROUP BY b.capture_batch_id
                            HAVING COUNT(m.cluster) = 0
                            """,
                            capture_batch_ids,
                        ).fetchall()
                    ]
                    if empty_batch_ids:
                        empty_placeholders = ",".join("?" for _ in empty_batch_ids)
                        conn.execute(
                            f"DELETE FROM capture_batches WHERE capture_batch_id IN ({empty_placeholders})",
                            empty_batch_ids,
                        )
            conn.commit()
    if delete_artifacts:
        for artifact_dir in selection.artifact_dirs:
            if artifact_dir.exists():
                shutil.rmtree(artifact_dir)


def select_orphan_artifacts(*, db_path: Path, out_dir: Path) -> CleanupSelection:
    known_capture_ids = set()
    if db_path.exists():
        init_db(db_path)
        with sqlite3.connect(db_path) as conn:
            known_capture_ids = {row[0] for row in conn.execute("SELECT capture_id FROM captures")}
    capture_root = out_dir / "captures"
    if not capture_root.exists():
        return CleanupSelection()
    artifact_dirs = [
        path
        for path in sorted(capture_root.iterdir())
        if path.is_dir() and path.name not in known_capture_ids
    ]
    return CleanupSelection(artifact_dirs=artifact_dirs)


def should_select_capture(
    *,
    timestamp: str,
    expires_at: Optional[str],
    now,
    expired: bool,
    older_than_delta,
) -> bool:
    selected = False
    if expired and expires_at:
        selected = parse_timestamp(expires_at) <= now
    if older_than_delta is not None:
        selected = selected or (parse_timestamp(timestamp) <= (now - older_than_delta))
    return selected
