-- Dropping this column makes every encrypted run's payload permanently
-- unrecoverable: the wrapped DEK has no other copy, and the ciphertext on the
-- destinations is unreadable without it. That is the intended consequence of
-- client-side encryption, not a bug, but it is irreversible -- so a downgrade
-- that discards this column is a data-destroying operation for any run that had
-- encryption enabled, and should be preceded by the same key-escrow decision an
-- operator would make before deleting a KEK.
ALTER TABLE runs DROP COLUMN IF EXISTS key_envelope;
