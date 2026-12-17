-- flags: 1 detail purged, 2 incomplete, 4 unknown receipt time, 8 date conflict.
-- Legacy verdict rows have no snapshot horizon and no chain of previous observations.
INSERT INTO ptr_observation_summary(operation,receipt_at,last_outcome,outcome_at,observed_present_at,flags)
SELECT operation,
 CASE WHEN receipt_at>0 THEN receipt_at END,
 CASE WHEN outcome IN ('applied','rescinded','not_taken') AND outcome_at>=receipt_at AND receipt_at>0 THEN outcome END,
 CASE WHEN outcome IN ('applied','rescinded','not_taken') AND outcome_at>=receipt_at AND receipt_at>0 THEN outcome_at END,
 CASE WHEN outcome='applied' AND outcome_at>=receipt_at AND receipt_at>0 THEN outcome_at END,
 CASE WHEN log_id IS NULL THEN 6
 WHEN receipt_at IS NULL OR receipt_at<=0 THEN 14
 WHEN outcome='acknowledged' THEN 0
 WHEN outcome NOT IN ('applied','rescinded','not_taken') THEN 10
 WHEN outcome_at IS NULL OR outcome_at<receipt_at THEN 10
 ELSE 2 END
FROM ptr_history_source WHERE operation>? AND operation<=? AND state='acknowledged'
 AND (log_id IS NULL OR linked)
ON CONFLICT(operation) DO NOTHING;
