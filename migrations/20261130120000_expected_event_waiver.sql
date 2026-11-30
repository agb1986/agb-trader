-- An expected event whose basket halted, was missed or settled unfilled is never fulfilled:
-- no job completes it, so it showed in agb.overdue for good, and agb.job_acknowledgement only
-- covers failed jobs. A waiver is the operator's record that the event will not happen, and
-- why. It leaves agb.overdue; the basket's own state and alerts stay as they were.

CREATE TABLE agb.expected_event_waiver (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    expected_event_id bigint NOT NULL UNIQUE REFERENCES agb.expected_event,
    actor             agb.actor NOT NULL,
    reason            text NOT NULL CHECK (reason <> ''),
    at                timestamptz NOT NULL DEFAULT now()
);
SELECT agb.make_append_only('agb.expected_event_waiver');

-- Only an approval request or a submission is waived, and only for a period whose live basket
-- ended without trading: halted, missed, rejected or unfilled. Anything else has a clean
-- outcome pending or is a real fault to fix, not to wave through.
CREATE FUNCTION agb.waive_ended_basket_only() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    event agb.expected_event;
BEGIN
    SELECT * INTO event FROM agb.expected_event WHERE id = NEW.expected_event_id;
    IF event.kind NOT IN ('approval_request', 'submission') THEN
        RAISE EXCEPTION 'expected event % is a %: only an approval_request or a submission is waived',
            event.id, event.kind USING ERRCODE = 'check_violation';
    END IF;
    IF EXISTS (SELECT 1 FROM agb.expected_event_completion WHERE expected_event_id = event.id) THEN
        RAISE EXCEPTION 'expected event % was fulfilled: nothing to waive', event.id
            USING ERRCODE = 'check_violation';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM agb.basket_state s
        WHERE s.kind = 'live' AND s.period = event.period
          AND s.state IN ('halted', 'missed', 'rejected', 'unfilled')
    ) THEN
        RAISE EXCEPTION 'no live basket for % ended without trading: its % is not waived',
            event.period, event.kind USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER waive_ended_basket_only BEFORE INSERT ON agb.expected_event_waiver
    FOR EACH ROW EXECUTE FUNCTION agb.waive_ended_basket_only();

-- As before, and a waived event is left out too.
CREATE OR REPLACE FUNCTION agb.overdue_at(at timestamptz)
RETURNS TABLE (expected_event_id bigint, kind text, period text, due_at timestamptz, reason text)
LANGUAGE sql STABLE AS $$
    SELECT e.id, e.kind, e.period, e.due_at, 'past_due'
    FROM agb.expected_event e
    WHERE e.due_at < at
      AND NOT EXISTS (
          SELECT 1 FROM agb.expected_event_completion c WHERE c.expected_event_id = e.id)
      AND NOT EXISTS (
          SELECT 1 FROM agb.expected_event_waiver w
          WHERE w.expected_event_id = e.id AND w.at <= overdue_at.at)
      AND NOT EXISTS (
          SELECT 1 FROM agb.job_event f
          WHERE f.job_id = e.job_id
            AND f.event = 'failed'
            AND (f.at < overdue_at.at - agb.failed_overdue_age()
                 OR EXISTS (
                     SELECT 1 FROM agb.job_acknowledgement a
                     WHERE a.job_id = f.job_id AND a.at <= overdue_at.at)))
    UNION ALL
    SELECT NULL, 'submission', NULL, at + agb.rebalance_horizon(), 'no_rebalance_within_horizon'
    WHERE NOT EXISTS (
        SELECT 1 FROM agb.expected_event e
        WHERE e.kind = 'submission'
          AND e.due_at > at
          AND e.due_at <= at + agb.rebalance_horizon())
    ORDER BY 4, 1
$$;

GRANT SELECT ON agb.expected_event_waiver
    TO scheduler, pipeline, execution, bot, ui, backup, cli, research;
GRANT INSERT ON agb.expected_event_waiver TO cli;
