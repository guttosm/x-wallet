-- +goose Up
-- The decision of the KYC check of each onboarding. A command sent again, after the
-- saga did not get the answer, is answered with the decision already taken. The CPF itself is
-- not kept: only a hash, to find a customer checked before.
CREATE TABLE kyc_checks (
    onboarding_id UUID        PRIMARY KEY,
    cpf_hash      TEXT        NOT NULL,
    verified      BOOLEAN     NOT NULL,
    reason        TEXT        NOT NULL DEFAULT '',
    checked_at    TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE kyc_checks;
