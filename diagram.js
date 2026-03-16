/* ── Node data ─────────────────────────────────────────────────────────── */
const NODES = {
  db: {
    icon: '🗄', title: 'Databases', badge: 'CDC',
    accent: '#c0392b',
    desc: 'Row-level change capture via Debezium. INSERT / UPDATE / DELETE mutations streamed from binary log — no polling, no triggers.',
    stats: [['Events/day','~2M'], ['Lag','<50ms'], ['Sources','PG · MySQL · Snow']],
    overview: 'Change Data Capture taps directly into the database binary log (WAL for Postgres, binlog for MySQL). Every row mutation is captured with before/after images and pushed to Kafka with zero impact on the database workload.',
    checklist: [
      'Enable WAL-level logical replication on Postgres (wal_level=logical)',
      'Set binlog_format=ROW for MySQL — never STATEMENT',
      'Deploy one Debezium connector per schema / service boundary',
      'Include before + after row images in the event payload',
      'Tag payload with data classification: PII, PHI, FINANCIAL',
      'Route to Kafka topic: audit.db.<schema_name>',
      'Test failover — connector must resume from last offset on restart',
    ],
    schema: `{
  "event_id":   "uuid-v4",
  "source":     "postgres.orders",
  "op":         "UPDATE",          // I | U | D | R
  "ts_utc":     "2024-03-09T14:22:11.443Z",
  "actor":      "svc-etl-orders",
  "before":     { "status": "PENDING" },
  "after":      { "status": "SHIPPED" },
  "fingerprint":"sha256:a3f9c..."
}`,
    tools: ['Debezium', 'Kafka Connect', 'Apache Avro', 'Schema Registry'],
  },

  api: {
    icon: '🌐', title: 'API Gateway', badge: 'HTTP',
    accent: '#1a5276',
    desc: 'Request/response audit middleware. Captures caller identity, endpoint, response code, latency, and payload hash — never raw PII.',
    stats: [['RPS','12k'], ['P99 overhead','<2ms'], ['PII masking','on']],
    overview: 'A lightweight middleware plugin (Kong / Nginx) intercepts every API call before forwarding. Sensitive fields are hashed or masked. The resulting audit record carries a trace-ID that links the gateway log to downstream service logs.',
    checklist: [
      'Inject audit middleware at gateway — not at each service',
      'Capture: caller_id, method, path, status, latency_ms',
      'Hash request body SHA-256 — never log raw payloads',
      'Propagate X-Trace-ID header through all downstream calls',
      'Mask / redact PII fields before emitting to Kafka',
      'Alert on 403/401 rate spikes — potential brute-force signal',
      'Sample at 100% for auth endpoints; 10% for read-only',
    ],
    schema: `{
  "event_id":   "uuid-v4",
  "source":     "api-gateway",
  "caller_id":  "user:ada.lovelace",
  "method":     "DELETE",
  "path":       "/api/v2/users/99",
  "status":     200,
  "latency_ms": 42,
  "ip_geo":     "US-CA",
  "trace_id":   "x-trace-abc123",
  "body_hash":  "sha256:cc29..."
}`,
    tools: ['Kong Gateway', 'OpenTelemetry', 'JWT / OAuth 2', 'Apache Avro'],
  },

  etl: {
    icon: '⚙', title: 'ETL / ELT Jobs', badge: 'Batch',
    accent: '#2c7a4b',
    desc: 'Pipeline-level audit: job start/end, row counts in vs out, schema hashes, data quality check results per run.',
    stats: [['Jobs/hr','340'], ['SLA','99.7%'], ['DQ checks','18/job']],
    overview: 'Every batch pipeline emits structured audit events at start, at each quality checkpoint, and at completion. Row-count deltas and schema hashes catch silent data loss or drift before downstream consumers see it.',
    checklist: [
      'Emit job_start event with run_id and estimated row count',
      'Hash source schema + destination schema — alert on mismatch',
      'Log rows_read vs rows_written — alert on >1% drop',
      'Run Great Expectations suite — log pass/fail per assertion',
      'Emit job_end with duration_s and sla_met boolean',
      'Tag with lineage: upstream_dataset → downstream_dataset',
      'Store run_id in all downstream records for traceability',
    ],
    schema: `{
  "event_id":      "uuid-v4",
  "job_id":        "dbt-daily-orders-v3",
  "run_id":        "run-20240309-0420",
  "phase":         "COMPLETE",
  "rows_read":     482900,
  "rows_written":  482900,
  "schema_hash_src": "sha256:b1c...",
  "schema_hash_dst": "sha256:b1c...",
  "dq_passed":     18,
  "dq_failed":     0,
  "sla_met":       true,
  "duration_s":    142
}`,
    tools: ['dbt', 'Apache Airflow', 'Great Expectations', 'OpenLineage'],
  },

  user: {
    icon: '👤', title: 'User / IAM', badge: 'Access',
    accent: '#6c3483',
    desc: 'Every privileged user action: data queries, bulk exports, role changes, login events — tied to verified identity.',
    stats: [['Active users','2,400'], ['Roles','14'], ['Bulk threshold','>10k rows']],
    overview: 'Tracks the human (or service account) layer. Bulk exports, unusual access hours, permission changes, and off-scope resource access are the leading signals for insider threat and compliance violations.',
    checklist: [
      'Log every data access event: user + resource + row_count',
      'Capture permission grants/revocations with grantor identity',
      'Flag bulk exports above threshold (configurable, default 10k rows)',
      'Record all login events including SSO assertion timestamps',
      'Store session context: IP, device fingerprint, MFA status',
      'Tie events to HR offboarding triggers for access review',
      'Require approval + justification fields for sensitive exports',
    ],
    schema: `{
  "event_id":     "uuid-v4",
  "actor":        "user:john.smith",
  "action":       "DATA_EXPORT",
  "resource":     "table:payments.transactions",
  "row_count":    85000,
  "sensitivity":  "CONFIDENTIAL",
  "justification":"Q4 audit request #JIRA-4421",
  "approved_by":  "mgr:alice.chen",
  "mfa_verified": true
}`,
    tools: ['Okta / SSO', 'AWS IAM', 'Open Policy Agent', 'LDAP'],
  },

  ingestion: {
    icon: '📨', title: 'Kafka Event Broker', badge: 'Streaming',
    accent: '#c0392b',
    desc: 'Central audit bus. Four source topics, Schema Registry contract enforcement, dead-letter queue for malformed events, 30-day hot retention.',
    stats: [['Topics','4 source + 1 DLQ'], ['Replication','3×'], ['Retention','30 days']],
    overview: 'Apache Kafka acts as the single point of convergence for all audit events. Schema Registry rejects any event that fails Avro validation — malformed records go to audit.dlq for investigation. Exactly-once semantics prevent duplicate audit records.',
    checklist: [
      'Separate topic per source: audit.db · audit.api · audit.etl · audit.iam',
      'Schema Registry enforces Avro — reject invalid events at producer',
      'Dead-letter topic: audit.dlq — alert on any DLQ message',
      'Replication factor = 3, min.insync.replicas = 2',
      'Retention = 30 days for replay; set cleanup.policy=delete',
      'Enable exactly-once semantics (enable.idempotence=true)',
      'Monitor consumer lag — alert if any consumer > 5 min behind',
    ],
    schema: `# Kafka topic config (audit.db.orders)
partitions:              12
replication.factor:      3
retention.ms:            2592000000   # 30 days
compression.type:        snappy
min.insync.replicas:     2
unclean.leader.election: false`,
    tools: ['Apache Kafka', 'Confluent Schema Registry', 'Apache Avro', 'Kafka Connect'],
  },

  enrich: {
    icon: '🔬', title: 'Enrichment Engine', badge: 'Flink',
    accent: '#1a5276',
    desc: 'Attaches geo-IP, user metadata, data classification labels, sensitivity tiers. Normalises timestamps to UTC. Computes SHA-256 event fingerprint.',
    stats: [['Throughput','50k ev/s'], ['Added fields','18'], ['Latency','<30ms']],
    overview: 'A Flink streaming job joins raw audit events against three lookup sources: user profiles, a MaxMind geo-IP database, and the data catalog classification table. Every enriched event gets a cryptographic fingerprint for tamper detection downstream.',
    checklist: [
      'Join actor_id → HR user profile (name, department, role)',
      'Enrich source IP → geo-region using MaxMind GeoLite2',
      'Look up resource → classification label from data catalog',
      'Normalise all timestamps to UTC ISO-8601 (no local time)',
      'Compute fingerprint: SHA-256(event_id + ts + payload_bytes)',
      'Add sensitivity_tier: PUBLIC / INTERNAL / CONFIDENTIAL / RESTRICTED',
      'Route RESTRICTED events to separate high-priority partition',
    ],
    schema: `# Fields added by enrichment
"user_name":          "John Smith",
"user_dept":          "Finance",
"user_role":          "analyst",
"geo_region":         "US-CA",
"data_class":         "CONFIDENTIAL",
"sensitivity_tier":   "RESTRICTED",
"fingerprint":        "sha256:d4e7f...",
"ts_utc_norm":        "2024-03-09T14:22:11.443Z"`,
    tools: ['Apache Flink', 'MaxMind GeoIP2', 'Apache Kafka', 'Data Catalog API'],
  },

  detect: {
    icon: '🔍', title: 'Anomaly Detector', badge: 'Rules+ML',
    accent: '#f39c12',
    desc: 'Two-tier detection: synchronous rule engine for known patterns + async ML model for behavioural anomalies. Fires alerts with severity P0–P3.',
    stats: [['Active rules','47'], ['ML models','3'], ['False-positive rate','0.3%']],
    overview: 'The rule engine fires inline using Flink CEP and handles deterministic patterns (bulk export, off-hours access, schema drift). The ML layer runs asynchronously against a 90-day user behaviour baseline and scores statistical anomalies. Both layers emit structured alert events.',
    checklist: [
      'Rule: single user exports >10k rows within 60-min window',
      'Rule: resource access outside business hours AND VPN=false',
      'Rule: schema change on production table without linked change-request',
      'Rule: permission escalation not matching approved change ticket',
      'ML: baseline per-user behaviour — flag 3σ deviation',
      'ML: cross-resource access pattern anomaly (lateral movement signal)',
      'Alert routing: P0 → SIEM+page, P1 → SIEM+ticket, P2–P3 → ticket',
    ],
    schema: `{
  "alert_id":        "alert-uuid",
  "rule_id":         "BULK_EXPORT_001",
  "severity":        "P1",
  "actor":           "user:john.smith",
  "triggered_at":    "2024-03-09T14:22Z",
  "context_events":  ["evt-1", "evt-2", "evt-3"],
  "ml_score":        0.94,
  "routed_to":       ["siem", "pagerduty"],
  "runbook":         "https://wiki/runbooks/bulk-export"
}`,
    tools: ['Flink CEP', 'Python / scikit-learn', 'Splunk', 'PagerDuty'],
  },

  hot: {
    icon: '⚡', title: 'Hot Store', badge: 'ClickHouse',
    accent: '#c0392b',
    desc: 'Last 90 days. Columnar OLAP. Sub-200ms queries. Powers live dashboards and incident investigation. Indexed by user, resource, time.',
    stats: [['Query P99','<200ms'], ['Size','4.2 TB'], ['TTL','90 days → S3']],
    overview: 'ClickHouse provides the query performance needed for live dashboards and interactive incident investigation. ReplacingMergeTree handles late-arriving duplicate events. A TTL rule automatically migrates data to S3 Parquet after 90 days.',
    checklist: [
      'Partition table by toYYYYMM(ts) for efficient pruning',
      'Primary sort key: (source, actor, ts)',
      'Secondary index on resource and action_type columns',
      'Enable TTL: auto-move rows to S3 after 90 days',
      'Replicate across 2 shards for HA — replication factor 2',
      'Grant SELECT only — no direct INSERT from application layer',
      'Materialised view for per-user aggregates (dashboard fast path)',
    ],
    schema: `CREATE TABLE audit_events (
  event_id   UUID,
  source     LowCardinality(String),
  actor      String,
  action     String,
  resource   String,
  ts         DateTime64(3, 'UTC'),
  sensitivity LowCardinality(String),
  fingerprint String,
  payload    String          -- compressed JSON blob
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (source, actor, ts)
TTL ts + INTERVAL 90 DAY TO VOLUME 's3_warm';`,
    tools: ['ClickHouse', 'Kafka Consumer (native)', 'Grafana', 'RBAC'],
  },

  warm: {
    icon: '🗂', title: 'Warm Store', badge: 'Parquet / S3',
    accent: '#2c7a4b',
    desc: '90 days – 2 years. Partitioned Parquet on object storage. Queryable via Athena. Nightly lifecycle job compresses and registers new partitions.',
    stats: [['Query time','2–30s'], ['Size','38 TB'], ['Format','Parquet + Zstd']],
    overview: 'ClickHouse TTL offloads data to partitioned Parquet files on S3. AWS Glue Data Catalog auto-registers new partitions so Athena queries immediately see new data. S3 Object Lock prevents accidental deletion.',
    checklist: [
      'Partition layout: s3://audit/year=YYYY/month=MM/source=X/',
      'File format: Parquet with Zstandard compression level 9',
      'Target file size: 128–512 MB for Athena scan efficiency',
      'Glue Crawler runs nightly — registers new partitions automatically',
      'Enforce S3 Object Lock (Governance mode) for accidental delete protection',
      'Query via Athena only — enforce result-set encryption',
      'Validate Parquet checksums after each ClickHouse TTL migration',
    ],
    schema: `# S3 partition layout
s3://audit-logs-prod/
  year=2024/
    month=03/
      source=api/
        audit-20240309-part-0001.parquet   (256MB)
        audit-20240309-part-0002.parquet
      source=db/
        audit-20240309-part-0001.parquet
  year=2024/
    month=02/ ...`,
    tools: ['AWS S3', 'Apache Parquet', 'AWS Athena', 'Glue Data Catalog'],
  },

  cold: {
    icon: '🧊', title: 'Cold Archive', badge: 'WORM / Glacier',
    accent: '#6c3483',
    desc: '2–7 years. Write-once read-many. Cryptographically sealed per batch. Compliant with SOX, HIPAA, GDPR Art.30. Restore SLA: 4 hours.',
    stats: [['Retention','2–7 years'], ['Encryption','AES-256'], ['Restore SLA','4 hours']],
    overview: 'The compliance tier. Every batch is sealed with a chain-of-custody manifest containing a Merkle-style hash tree. S3 Object Lock in Compliance mode prevents ANY deletion — even by the AWS root account. Restore requires dual approval (break-glass).',
    checklist: [
      'S3 Object Lock mode: COMPLIANCE (not Governance — cannot be overridden)',
      'Set retention = 7 years minimum; review per regulation annually',
      'Generate chain-of-custody manifest: SHA-256 Merkle tree per batch',
      'Encrypt with AES-256 using customer-managed KMS key',
      'KMS key rotation enabled; key policy requires dual-control access',
      'Test restore procedure quarterly — document against 4h SLA',
      'Every cold-store access is itself audit-logged in a separate trail',
    ],
    schema: `{
  "manifest_id":   "2024-03-cold-001",
  "batch_files":   1240,
  "total_rows":    48209000,
  "root_hash":     "sha256:f9a3b...",
  "sealed_at":     "2024-04-01T00:00:00Z",
  "sealed_by":     "svc-archiver",
  "kms_key_arn":   "arn:aws:kms:us-east-1:...",
  "retain_until":  "2031-04-01",
  "regulations":   ["SOX", "HIPAA", "GDPR-Art30"]
}`,
    tools: ['AWS S3 Glacier', 'S3 Object Lock WORM', 'AWS KMS', 'Break-glass Runbook'],
  },

  dash: {
    icon: '📊', title: 'Audit Dashboard', badge: 'Grafana',
    accent: '#1a5276',
    desc: 'Live lineage views, access heatmaps, anomaly feed, pipeline health. Role-gated views per persona: Security, Engineering, Compliance.',
    stats: [['Personas','3 role views'], ['Refresh','5s'], ['Source','ClickHouse']],
    overview: 'Grafana connects to ClickHouse via native plugin. Three separate dashboards are enforced by row-level security: Security sees anomaly alerts and user behaviour; Engineering sees pipeline SLA and schema drift; Compliance sees regulation posture and export logs.',
    checklist: [
      'Security dashboard: anomaly feed, alert timeline, user heatmap',
      'Engineering dashboard: pipeline SLA, row-count trend, schema drift alert',
      'Compliance dashboard: data access by classification, export log, DSAR queue',
      'Enforce Grafana RBAC — users see only their permitted resources',
      'Export to PDF requires approval + itself creates an audit log event',
      'Alert panel refreshes every 5s; SLA panels refresh every 60s',
    ],
    schema: `# Grafana data source (ClickHouse)
type: clickhouse
url:  https://clickhouse-prod:8443
auth: tls-client-certificate
db:   audit
maxOpenConns:    25
queryTimeout:    30s
defaultDatabase: audit`,
    tools: ['Grafana', 'ClickHouse Plugin', 'Keycloak SSO', 'Grafana RBAC'],
  },

  compliance: {
    icon: '📋', title: 'Compliance Reports', badge: 'Scheduled',
    accent: '#c0392b',
    desc: 'Automated SOX, GDPR DSAR, HIPAA reports on daily / quarterly / on-demand schedules. Each PDF is cryptographically signed with an RFC 3161 timestamp.',
    stats: [['Schedules','Daily · Qtr · On-demand'], ['Signature','RFC 3161 TSA'], ['Delivery','Secure portal']],
    overview: 'A Python worker queries Athena for the reporting period, builds the PDF with chain-of-custody metadata, signs it with an RFC 3161 timestamp authority, and delivers via encrypted email or a secure download portal. The report generation event is itself logged.',
    checklist: [
      'SOX: daily access report on all FINANCIAL-classified tables',
      'GDPR DSAR: generate individual data access history within 30-day deadline',
      'HIPAA: PHI access log with covered-entity breakdown',
      'Sign each PDF with RFC 3161 TSA — verifiable by recipient',
      'Include batch root_hash verifiable against cold-store manifest',
      'Report generation event is logged as audit.compliance.report_generated',
      'Deliver via encrypted channel only — never plain email attachment',
    ],
    schema: `{
  "report_type":    "SOX-ACCESS-DAILY",
  "period":         "2024-03-09",
  "generated_at":   "2024-03-10T06:00:00Z",
  "query_row_count":14820,
  "source_hash":    "sha256:c2d4...",
  "pdf_sha256":     "sha256:99af...",
  "tsa_token":      "rfc3161:MIIHXgYJKoZI...",
  "delivered_to":   ["compliance@acme.com"]
}`,
    tools: ['Python / WeasyPrint', 'RFC 3161 TSA', 'AWS Athena', 'Secure Portal'],
  },

  siem: {
    icon: '🛡', title: 'SIEM & Alerting', badge: 'PagerDuty',
    accent: '#2c7a4b',
    desc: 'P0/P1 alerts forward to Splunk and PagerDuty within 90s. SIEM indexes enriched events for threat hunting. P2–P3 auto-create Jira tickets.',
    stats: [['P0 MTTA','<90s'], ['Severities','P0–P3'], ['Splunk index','audit_prod']],
    overview: 'The anomaly detector forwards structured alert events to both Splunk (for SIEM correlation and threat hunting) and PagerDuty (for on-call paging). Splunk correlation rules can chain multiple low-severity events into a higher-severity incident.',
    checklist: [
      'Forward all P0 + P1 alerts to both Splunk AND PagerDuty simultaneously',
      'Include runbook URL in every alert payload',
      'Require acknowledgement within 15 min for P0 — auto-escalate otherwise',
      'Splunk correlation rule: chain 3× P2 from same actor → promote to P0',
      'Weekly threat hunt query: Splunk search across 90-day hot-store index',
      'P2 + P3 alerts auto-create Jira tickets with alert context',
      'Monthly false-positive review — tune rules / retrain ML models',
    ],
    schema: `{
  "alert_id":          "alert-uuid",
  "severity":          "P0",
  "title":             "Bulk PII Export — Unapproved",
  "actor":             "user:john.smith",
  "runbook":           "https://wiki/runbooks/bulk-export",
  "pagerduty_service": "data-security-oncall",
  "splunk_index":      "audit_prod",
  "escalate_after_s":  900,
  "auto_ticket":       false
}`,
    tools: ['Splunk', 'Datadog', 'PagerDuty', 'Jira'],
  },
};

/* ── Build diagram ─────────────────────────────────────────────────────── */
const LAYERS = [
  {
    num: '01', name: 'Event Sources', cols: 'g4',
    nodes: ['db','api','etl','user'],
    fanout: { from: 4, to: 1 }
  },
  {
    num: '02', name: 'Ingestion', cols: 'g1',
    nodes: ['ingestion'],
    fanout: { from: 1, to: 2 }
  },
  {
    num: '03', name: 'Processing', cols: 'g2',
    nodes: ['enrich','detect'],
    fanout: { from: 2, to: 3 }
  },
  {
    num: '04', name: 'Storage Tiers', cols: 'g3',
    nodes: ['hot','warm','cold'],
    fanout: { from: 3, to: 3 }
  },
  {
    num: '05', name: 'Consumption & Compliance', cols: 'g3',
    nodes: ['dash','compliance','siem'],
    fanout: null
  },
];

function buildDiagram() {
  const area = document.getElementById('diagramLayers');
  area.innerHTML = '';

  LAYERS.forEach((layer, li) => {
    // Layer header
    const header = document.createElement('div');
    header.className = 'layer-header';
    header.innerHTML = `
      <span class="layer-num">${layer.num}</span>
      <span class="layer-name">${layer.name}</span>
      <div class="layer-line"></div>
    `;
    area.appendChild(header);

    // Node grid
    const grid = document.createElement('div');
    grid.className = `node-grid ${layer.cols}`;

    layer.nodes.forEach((key, ni) => {
      const d = NODES[key];
      const card = document.createElement('div');
      card.className = 'node';
      card.style.setProperty('--node-accent', d.accent);
      card.style.animationDelay = `${(li * 4 + ni) * 0.07}s`;
      card.dataset.key = key;

      const statsHtml = d.stats.map(([label, val]) =>
        `<span class="stat">${label}: <strong>${val}</strong></span>`
      ).join('');

      card.innerHTML = `
        <div class="node-head">
          <span class="node-title">${d.icon}  ${d.title}</span>
          <span class="node-badge">${d.badge}</span>
        </div>
        <div class="node-desc">${d.desc}</div>
        <div class="node-stats">${statsHtml}</div>
      `;

      card.addEventListener('click', () => showDetail(key, card));
      grid.appendChild(card);
    });

    area.appendChild(grid);

    // Connector SVG between layers
    if (layer.fanout) {
      const conn = document.createElement('div');
      conn.className = 'connector';
      const { from, to } = layer.fanout;
      conn.innerHTML = buildConnectorSVG(from, to);
      area.appendChild(conn);
    }

    // Spacer between layers
    const spacer = document.createElement('div');
    spacer.style.height = '20px';
    area.appendChild(spacer);
  });
}

function buildConnectorSVG(fromCount, toCount) {
  const W = 1000, H = 44;
  const fromPositions = positions(fromCount, W);
  const toPositions   = positions(toCount,   W);

  const lines = [];
  // Many-to-many: each from connects to each to proportionally
  // For simplicity: fan all froms to midpoint if toCount=1, spread otherwise
  fromPositions.forEach(fx => {
    toPositions.forEach(tx => {
      lines.push(`<line x1="${fx}" y1="0" x2="${tx}" y2="${H}" 
        stroke="#c8c0b4" stroke-width="1.2" class="flow-dash"/>`);
    });
  });

  // Arrow heads
  const arrows = toPositions.map(tx =>
    `<polygon points="${tx},${H} ${tx-5},${H-9} ${tx+5},${H-9}" fill="#c0392b" opacity="0.7"/>`
  ).join('');

  return `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">${lines.join('')}${arrows}</svg>`;
}

function positions(count, width) {
  if (count === 1) return [width / 2];
  return Array.from({length: count}, (_, i) =>
    (width / (count + 1)) * (i + 1)
  );
}

/* ── Sidebar detail ───────────────────────────────────────────────────── */
let activeNode = null;

function showDetail(key, cardEl) {
  const d = NODES[key];

  // Mark active card
  document.querySelectorAll('.node').forEach(n => n.classList.remove('active'));
  if (cardEl) cardEl.classList.add('active');
  activeNode = key;

  // Update sidebar header
  document.getElementById('sidebarTitle').textContent = `${d.icon}  ${d.title}`;
  document.getElementById('sidebarEyebrow').textContent = d.badge + ' · Detail View';

  const toolsHtml = d.tools.map(t =>
    `<span class="tool-tag">${t}</span>`
  ).join('');

  const checkHtml = d.checklist.map(c =>
    `<li>${c}</li>`
  ).join('');

  document.getElementById('sidebarBody').innerHTML = `
    <div class="detail-sec">
      <div class="detail-sec-title">Overview</div>
      <div class="detail-overview">${d.overview}</div>
    </div>
    <div class="detail-sec">
      <div class="detail-sec-title">Implementation Checklist</div>
      <ul class="checklist">${checkHtml}</ul>
    </div>
    <div class="detail-sec">
      <div class="detail-sec-title">Schema / Config</div>
      <div class="code-block">${escHtml(d.schema)}</div>
    </div>
    <div class="detail-sec">
      <div class="detail-sec-title">Key Tools</div>
      <div class="tool-strip">${toolsHtml}</div>
    </div>
  `;
}

function escHtml(str) {
  return str.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}

/* ── Nav tabs ─────────────────────────────────────────────────────────── */
function initTabs() {
  document.querySelectorAll('.nav-tab').forEach(tab => {
    tab.addEventListener('click', () => {
      document.querySelectorAll('.nav-tab').forEach(t => t.classList.remove('active'));
      tab.classList.add('active');
      // All layers visible for now — could filter here
    });
  });
}

/* ── Init ─────────────────────────────────────────────────────────────── */
document.addEventListener('DOMContentLoaded', () => {
  buildDiagram();
  initTabs();

  // Auto-select first node
  const firstCard = document.querySelector('.node');
  if (firstCard) showDetail(firstCard.dataset.key, firstCard);
});
