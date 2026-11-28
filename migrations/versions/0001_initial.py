"""Initial schema: users, items, claims, submissions, review observations, review decisions.

Revision ID: 0001
Revises:
Create Date: 2026-11-28
"""
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE users (
            id          text PRIMARY KEY,
            name        text NOT NULL,
            can_work    boolean NOT NULL DEFAULT false,
            can_review  boolean NOT NULL DEFAULT false
        );

        -- One row per photo. Holds the item's current state and the current lease (if any).
        -- History lives in the append-only tables below.
        CREATE TABLE items (
            id                     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            photo_ref              text NOT NULL UNIQUE,
            state                  text NOT NULL DEFAULT 'needs_work'
                                   CHECK (state IN ('needs_work', 'needs_review', 'approved')),
            pass_number            int  NOT NULL DEFAULT 1,
            current_claim_id       uuid,
            claim_expires_at       timestamptz,
            current_submission_id  uuid,
            approved_decision_id   uuid,
            created_at             timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT items_claim_pair_chk
                CHECK ((current_claim_id IS NULL) = (claim_expires_at IS NULL)),
            CONSTRAINT items_approved_chk
                CHECK ((state = 'approved') = (approved_decision_id IS NOT NULL))
        );
        CREATE INDEX items_queue_idx ON items (state, created_at, id);

        -- Every lease ever granted (work or review). Never deleted.
        CREATE TABLE claims (
            id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            item_id      bigint NOT NULL REFERENCES items(id),
            user_id      text   NOT NULL REFERENCES users(id),
            kind         text   NOT NULL CHECK (kind IN ('work', 'review')),
            pass_number  int    NOT NULL,
            created_at   timestamptz NOT NULL DEFAULT now(),
            expires_at   timestamptz NOT NULL,
            consumed_at  timestamptz
        );
        CREATE INDEX claims_item_idx ON claims (item_id);

        -- Worker answers. id is the "submission revision ID" in the export.
        CREATE TABLE submissions (
            id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            item_id          bigint NOT NULL REFERENCES items(id),
            claim_id         uuid   NOT NULL UNIQUE REFERENCES claims(id),
            worker_id        text   NOT NULL REFERENCES users(id),
            pass_number      int    NOT NULL,
            answer_kind      text   NOT NULL CHECK (answer_kind IN ('count', 'unclear')),
            count            int,
            idempotency_key  text   NOT NULL,
            request_hash     text   NOT NULL,
            created_at       timestamptz NOT NULL DEFAULT now(),
            -- "unclear" is not zero: a count is required for 'count' and forbidden for 'unclear'.
            CONSTRAINT submissions_answer_chk CHECK (
                (answer_kind = 'count'   AND count IS NOT NULL AND count >= 0) OR
                (answer_kind = 'unclear' AND count IS NULL)
            ),
            CONSTRAINT submissions_worker_key_uniq UNIQUE (worker_id, idempotency_key)
        );
        CREATE INDEX submissions_item_idx ON submissions (item_id);

        -- The reviewer's blind answer, recorded before the worker's answer is revealed.
        CREATE TABLE review_observations (
            id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            item_id        bigint NOT NULL REFERENCES items(id),
            claim_id       uuid   NOT NULL UNIQUE REFERENCES claims(id),
            submission_id  uuid   NOT NULL REFERENCES submissions(id),
            reviewer_id    text   NOT NULL REFERENCES users(id),
            answer_kind    text   NOT NULL CHECK (answer_kind IN ('count', 'unclear')),
            count          int,
            created_at     timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT review_observations_answer_chk CHECK (
                (answer_kind = 'count'   AND count IS NOT NULL AND count >= 0) OR
                (answer_kind = 'unclear' AND count IS NULL)
            )
        );

        -- Approve / return decisions. id is the "review decision ID" in the export.
        CREATE TABLE review_decisions (
            id                 uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            item_id            bigint NOT NULL REFERENCES items(id),
            claim_id           uuid   NOT NULL UNIQUE REFERENCES claims(id),
            submission_id      uuid   NOT NULL REFERENCES submissions(id),
            observation_id     uuid   NOT NULL UNIQUE REFERENCES review_observations(id),
            reviewer_id        text   NOT NULL REFERENCES users(id),
            decision           text   NOT NULL CHECK (decision IN ('approve', 'return')),
            final_answer_kind  text,
            final_count        int,
            idempotency_key    text   NOT NULL,
            request_hash       text   NOT NULL,
            created_at         timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT review_decisions_final_chk CHECK (
                (decision = 'return' AND final_answer_kind IS NULL AND final_count IS NULL) OR
                (decision = 'approve' AND (
                    (final_answer_kind = 'count'   AND final_count IS NOT NULL AND final_count >= 0) OR
                    (final_answer_kind = 'unclear' AND final_count IS NULL)
                ))
            ),
            CONSTRAINT review_decisions_reviewer_key_uniq UNIQUE (reviewer_id, idempotency_key)
        );

        ALTER TABLE items
            ADD CONSTRAINT items_current_claim_fk      FOREIGN KEY (current_claim_id)      REFERENCES claims(id),
            ADD CONSTRAINT items_current_submission_fk FOREIGN KEY (current_submission_id) REFERENCES submissions(id),
            ADD CONSTRAINT items_approved_decision_fk  FOREIGN KEY (approved_decision_id)  REFERENCES review_decisions(id);

        -- History is append-only: block UPDATE/DELETE on answer and decision tables.
        CREATE FUNCTION forbid_history_change() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION '% is append-only', TG_TABLE_NAME;
        END $$;
        CREATE TRIGGER submissions_append_only BEFORE UPDATE OR DELETE ON submissions
            FOR EACH ROW EXECUTE FUNCTION forbid_history_change();
        CREATE TRIGGER review_observations_append_only BEFORE UPDATE OR DELETE ON review_observations
            FOR EACH ROW EXECUTE FUNCTION forbid_history_change();
        CREATE TRIGGER review_decisions_append_only BEFORE UPDATE OR DELETE ON review_decisions
            FOR EACH ROW EXECUTE FUNCTION forbid_history_change();

        -- Backstop for "workers cannot review their own submissions" (the app checks first).
        CREATE FUNCTION forbid_self_review() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF EXISTS (SELECT 1 FROM submissions s
                       WHERE s.item_id = NEW.item_id AND s.worker_id = NEW.reviewer_id) THEN
                RAISE EXCEPTION 'self review: % submitted an answer for item %', NEW.reviewer_id, NEW.item_id
                    USING ERRCODE = 'check_violation';
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER review_observations_no_self_review BEFORE INSERT ON review_observations
            FOR EACH ROW EXECUTE FUNCTION forbid_self_review();
        """
    )


def downgrade() -> None:
    op.execute(
        """
        ALTER TABLE items DROP CONSTRAINT items_current_claim_fk,
                          DROP CONSTRAINT items_current_submission_fk,
                          DROP CONSTRAINT items_approved_decision_fk;
        DROP TABLE review_decisions, review_observations, submissions, claims, items, users;
        DROP FUNCTION forbid_history_change();
        DROP FUNCTION forbid_self_review();
        """
    )
