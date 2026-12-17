-- Times use the same UTC Unix seconds as contrib_log. No inference from started_at.
CREATE TABLE IF NOT EXISTS ptr_observation_summary (
 operation TEXT PRIMARY KEY REFERENCES contrib_batch_attempts(id) ON DELETE RESTRICT
   REFERENCES ptr_delegated_items(operation) ON DELETE RESTRICT,
 receipt_at INTEGER, last_outcome TEXT CHECK(last_outcome IN ('applied','not_taken','rescinded')),
 outcome_at INTEGER, observed_present_at INTEGER, covered_through INTEGER,
 flags INTEGER NOT NULL DEFAULT 0 CHECK(flags BETWEEN 0 AND 15)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS ptr_history_migration (
 version INTEGER PRIMARY KEY, cursor TEXT, done INTEGER NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO ptr_history_migration(version) VALUES(1);
-- Both original cleanup triggers and the new before-delete lookup need this index.
CREATE UNIQUE INDEX IF NOT EXISTS ptr_receipt_log ON ptr_delegated_receipts(log_id);

-- Validate the immutable identity independently of the mutable outcome.
CREATE VIEW IF NOT EXISTS ptr_history_source AS
SELECT i.operation, c.committed_at AS receipt_at, c.outcome, c.outcome_at,
 a.state, r.log_id,
 (a.scope=i.scope AND a.spelling=i.spelling AND
  a.id=json_extract(i.member,'$.operation') AND a.ideal=json_extract(i.member,'$.ideal')
  AND a.spelling=json_extract(i.member,'$.spelling')
  AND lower(hex(a.hash))=lower(json_extract(i.member,'$.sha256'))
  AND a.source=json_extract(i.member,'$.site') AND a.post_id=json_extract(i.member,'$.post_id')
  AND (m.operation IS NULL OR (b.scope=i.scope AND b.destination=a.destination AND b.account=a.account))
  AND c.hash=a.hash AND c.tag=a.spelling AND c.kind='mapping_add' AND d.destination=a.destination) AS linked
FROM ptr_delegated_items i JOIN contrib_batch_attempts a ON a.id=i.operation
LEFT JOIN ptr_native_block_members m ON m.operation=i.operation
LEFT JOIN ptr_native_blocks b ON b.id=m.block_id
LEFT JOIN ptr_delegated_receipts r ON r.operation=i.operation
LEFT JOIN contrib_log c ON c.id=r.log_id
LEFT JOIN contrib_log_destinations d ON d.log_id=r.log_id;

CREATE TRIGGER IF NOT EXISTS ptr_capture_receipt AFTER INSERT ON ptr_delegated_receipts BEGIN
 SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM ptr_history_source WHERE operation=NEW.operation
 AND linked AND receipt_at>0 AND outcome='acknowledged') THEN RAISE(ABORT,'invalid history receipt') END;
 INSERT INTO ptr_observation_summary(operation,receipt_at)
 SELECT NEW.operation,committed_at FROM contrib_log WHERE id=NEW.log_id
 ON CONFLICT(operation) DO UPDATE SET receipt_at=coalesce(receipt_at,excluded.receipt_at),
 flags=flags | CASE WHEN receipt_at<>excluded.receipt_at THEN 10 ELSE 0 END;
END;

-- Capture changes in the same transaction, including manual rescissions.
-- A second-resolution clock cannot order conflicting verdicts at equal times.
CREATE TRIGGER IF NOT EXISTS ptr_capture_verdict AFTER UPDATE OF outcome,outcome_at ON contrib_log
WHEN NEW.outcome IN ('applied','not_taken','rescinded')
 AND EXISTS(SELECT 1 FROM ptr_delegated_receipts WHERE log_id=NEW.id)
BEGIN
 UPDATE ptr_observation_summary SET
 flags=flags | CASE WHEN NEW.outcome_at IS NULL OR NEW.outcome_at<receipt_at
  OR NEW.outcome_at<outcome_at OR (NEW.outcome_at=outcome_at AND NEW.outcome<>last_outcome)
  THEN 10 ELSE 0 END,
 observed_present_at=CASE WHEN NEW.outcome='applied' AND NEW.outcome_at>=receipt_at
  AND NEW.outcome_at>coalesce(observed_present_at,0) AND NEW.outcome_at>coalesce(outcome_at,0)
  THEN NEW.outcome_at ELSE observed_present_at END,
 covered_through=CASE WHEN NEW.outcome_at>coalesce(outcome_at,0) THEN NULL ELSE covered_through END,
 last_outcome=CASE WHEN NEW.outcome_at>=receipt_at AND NEW.outcome_at>coalesce(outcome_at,0)
  THEN NEW.outcome ELSE last_outcome END,
 outcome_at=CASE WHEN NEW.outcome_at>=receipt_at AND NEW.outcome_at>coalesce(outcome_at,0)
  THEN NEW.outcome_at ELSE outcome_at END
 WHERE operation=(SELECT operation FROM ptr_delegated_receipts WHERE log_id=NEW.id);
 SELECT CASE WHEN changes()<>1 THEN RAISE(ABORT,'missing observation summary') END;
END;

CREATE TRIGGER IF NOT EXISTS ptr_history_before_prune BEFORE DELETE ON contrib_log
WHEN EXISTS(SELECT 1 FROM ptr_delegated_receipts WHERE log_id=OLD.id)
BEGIN
 UPDATE ptr_observation_summary SET flags=flags|1
 WHERE operation=(SELECT operation FROM ptr_delegated_receipts WHERE log_id=OLD.id);
 SELECT CASE WHEN changes()<>1 THEN RAISE(ABORT,'missing history before purge') END;
END;
