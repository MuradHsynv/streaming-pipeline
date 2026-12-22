-- The id is a hash of the message origin and payload, not of the payload alone
ALTER TABLE dead_letters RENAME COLUMN payload_hash TO dead_letter_id;
